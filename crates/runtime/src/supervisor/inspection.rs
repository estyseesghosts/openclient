//! Diff, unbounded-item and export operations for one session.

use super::{Actor, CallerSettlement, Completion, SHELL_INSPECT_LIMIT};
use crate::commands::DiffOutcome;
use crate::commands::InspectionOutcome;
use crate::commands::VcsReadOutcome;
use crate::commands::VcsReadRequest;
use crate::export::ReasoningInclusion;
use crate::snapshot::Proof;
use identity::MessageId;
use identity::OperationTarget;
use identity::SessionKey;
use tokio::sync::oneshot;

impl Actor {
    pub(super) fn session_diff(
        &mut self,
        target: &OperationTarget,
        from: Option<MessageId>,
        to: Option<MessageId>,
        context: Option<u32>,
        completion: oneshot::Sender<DiffOutcome>,
    ) {
        let unavailable = |reason: &str| DiffOutcome::Unavailable {
            reason: reason.into(),
        };
        if target.session().server() != self.config.server {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(unavailable("diff belongs to another server")));
            return;
        }
        if !self.target_is_current(target) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(unavailable("diff target is stale; reselect the session")));
            return;
        }
        if from.is_some() {
            let key = (target.session().clone(), from.clone(), to.clone(), context);
            if let Some(files) = self
                .conversation
                .view_for(target.session())
                .and_then(|view| view.diff_cache.get(&key))
            {
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(DiffOutcome::Loaded {
                    files: files.clone(),
                }));
                return;
            }
        }
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(unavailable("offline; the diff cannot be read")));
            return;
        };
        let epoch = self.connection.epoch;
        let session = target.session().clone();
        let id = self.next_request();
        let mut settle = CallerSettlement::new(
            completion,
            DiffOutcome::Unavailable {
                reason: "the diff read was cancelled before dispatch".into(),
            },
            DiffOutcome::Unavailable {
                reason: "connection changed before the diff was known".into(),
            },
        );
        self.spawn_bulk_request(id, async move {
            settle.mark_dispatched();
            let result = super::bounded_request(client.inspection().diff(
                &session,
                from.as_ref(),
                to.as_ref(),
                context,
            ))
            .await;
            let completion = settle.take_sender();
            Completion::SessionDiff {
                epoch,
                session,
                from,
                to,
                context,
                completion,
                result,
            }
        });
    }

    /// Best-effort location spelling for one qualified session.
    pub(super) fn directory_for(&self, session: &SessionKey) -> Option<String> {
        self.sessions
            .all
            .iter()
            .find(|summary| &summary.key == session)
            .map(|summary| summary.location.clone())
            .filter(|location| !location.is_empty())
    }

    pub(super) fn export_session(
        &mut self,
        target: &OperationTarget,
        destination: std::path::PathBuf,
        format: crate::export::ExportFormat,
        include_reasoning: crate::export::ReasoningInclusion,
        completion: oneshot::Sender<crate::export::ExportOutcome>,
    ) {
        let include_reasoning = include_reasoning == crate::export::ReasoningInclusion::Include;
        let failed = |reason: &str| crate::export::ExportOutcome::Failed {
            reason: reason.into(),
        };
        if target.session().server() != self.config.server {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(failed("export target belongs to another server")));
            return;
        }
        if !self.target_is_current(target) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(failed("export target is stale; reselect the session")));
            return;
        }
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(failed("offline; the transcript cannot be exported")));
            return;
        };
        let session = target.session().clone();
        let id = self.next_request();
        let mut settle = CallerSettlement::new(
            completion,
            crate::export::ExportOutcome::Failed {
                reason: "the export was cancelled before dispatch".into(),
            },
            crate::export::ExportOutcome::Failed {
                reason: "connection changed before the export was known".into(),
            },
        );
        self.spawn_bulk_request(id, async move {
            settle.mark_dispatched();
            let result = match tokio::time::timeout(
                super::REQUEST_TIMEOUT,
                crate::export::export_session(
                    client,
                    session,
                    destination,
                    format,
                    if include_reasoning {
                        ReasoningInclusion::Include
                    } else {
                        ReasoningInclusion::Omit
                    },
                ),
            )
            .await
            {
                Ok(outcome) => outcome,
                Err(_) => crate::export::ExportOutcome::Failed {
                    reason: "the request timed out".into(),
                },
            };
            let completion = settle.take_sender();
            Completion::Export { completion, result }
        });
    }

    /// Reads aggregate session activity for one range.
    ///
    /// An all-zero answer is a real, empty range; a harness without the route
    /// is refused as unsupported instead.
    pub(super) fn session_stats(
        &mut self,
        query: &harness_api::StatsQuery,
        completion: oneshot::Sender<Result<harness_api::SessionStats, String>>,
    ) {
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(Err("offline; session statistics are unavailable".into())));
            return;
        };
        if !client.supports(harness_api::Feature::SessionStats) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(
                completion.send(Err(self
                    .refusal("this server does not support session statistics")
                    .into())),
            );
            return;
        }
        let query = query.clone();
        let id = self.next_request();
        let mut settle = CallerSettlement::new(
            completion,
            Err("the statistics read was cancelled before dispatch".into()),
            Err("connection changed before the statistics were read".into()),
        );
        self.spawn_bulk_request(id, async move {
            settle.mark_dispatched();
            let result = super::bounded_request(client.inspection().session_stats(&query)).await;
            let completion = settle.take_sender();
            Completion::SessionStats { completion, result }
        });
    }

    /// Opens one session's durable event log.
    ///
    /// The returned source is pulled by its owner. Nothing here retries a
    /// failed pull: the caller sees the server's own error and decides.
    pub(super) fn session_log(
        &mut self,
        session: SessionKey,
        after: Option<u64>,
        mode: harness_api::SessionLogMode,
        completion: oneshot::Sender<Result<crate::commands::SessionLogHandle, String>>,
    ) {
        if session.server() != self.config.server {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(Err("the session log belongs to another server".into())));
            return;
        }
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(Err("offline; the session log is unavailable".into())));
            return;
        };
        if !client.supports(harness_api::Feature::SessionLog) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(
                completion.send(Err(self
                    .refusal("this server does not support the session log")
                    .into())),
            );
            return;
        }
        let id = self.next_request();
        let mut settle = CallerSettlement::new(
            completion,
            Err("the session log read was cancelled before dispatch".into()),
            Err("connection changed before the session log was opened".into()),
        );
        self.spawn_bulk_request(id, async move {
            settle.mark_dispatched();
            let result =
                super::bounded_request(client.inspection().session_log(&session, after, mode))
                    .await;
            let completion = settle.take_sender();
            Completion::SessionLog { completion, result }
        });
    }

    /// Reads the permission ruleset applied at one location.
    ///
    /// An `Incompatible` error means the harness has no ruleset concept, while
    /// an empty ruleset means it has one and applies no rules. Both are kept
    /// distinct here: the error message is forwarded unchanged.
    pub(super) fn permission_rules(
        &mut self,
        directory: String,
        completion: oneshot::Sender<Result<harness_api::PermissionRuleset, String>>,
    ) {
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(Err("offline; permission rules are unavailable".into())));
            return;
        };
        if !client.supports(harness_api::Feature::PermissionRules) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(
                completion.send(Err(self
                    .refusal("this server does not support permission rules")
                    .into())),
            );
            return;
        }
        let id = self.next_request();
        let mut settle = CallerSettlement::new(
            completion,
            Err("the rules read was cancelled before dispatch".into()),
            Err("connection changed before the permission rules were read".into()),
        );
        self.spawn_bulk_request(id, async move {
            settle.mark_dispatched();
            let result =
                super::bounded_request(client.inspection().permission_rules(&directory)).await;
            let completion = settle.take_sender();
            Completion::PermissionRules { completion, result }
        });
    }

    /// Performs one VCS read at one location.
    pub(super) fn vcs_read(
        &mut self,
        directory: String,
        request: VcsReadRequest,
        completion: oneshot::Sender<Result<VcsReadOutcome, String>>,
    ) {
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(Err("offline; VCS state is unavailable".into())));
            return;
        };
        if !client.supports(harness_api::Feature::VcsRead) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(
                completion.send(Err(self
                    .refusal("this server does not support VCS reads")
                    .into())),
            );
            return;
        }
        let id = self.next_request();
        let mut settle = CallerSettlement::new(
            completion,
            Err("the VCS read was cancelled before dispatch".into()),
            Err("connection changed before the VCS read was known".into()),
        );
        self.spawn_bulk_request(id, async move {
            settle.mark_dispatched();
            let inspection = client.inspection();
            let result = match &request {
                VcsReadRequest::Info => super::bounded_request(inspection.vcs_info(&directory))
                    .await
                    .map(VcsReadOutcome::Info),
                VcsReadRequest::Status => super::bounded_request(inspection.vcs_status(&directory))
                    .await
                    .map(VcsReadOutcome::Status),
                VcsReadRequest::Base => super::bounded_request(inspection.vcs_base(&directory))
                    .await
                    .map(VcsReadOutcome::Base),
                VcsReadRequest::Branches { search, limit } => super::bounded_request(
                    inspection.vcs_branches(&directory, search.as_deref(), *limit),
                )
                .await
                .map(VcsReadOutcome::Branches),
                VcsReadRequest::Diff {
                    mode,
                    base,
                    context,
                    untracked,
                } => super::bounded_request(inspection.vcs_diff(
                    &directory,
                    *mode,
                    base.as_deref(),
                    *context,
                    *untracked,
                ))
                .await
                .map(VcsReadOutcome::Diff),
            };
            let completion = settle.take_sender();
            Completion::VcsRead { completion, result }
        });
    }

    /// Lists one directory at a location.
    ///
    /// An empty list is a real answer. A harness that cannot list files
    /// refuses with its reason instead.
    pub(super) fn list_files(
        &mut self,
        directory: String,
        path: String,
        completion: oneshot::Sender<Result<Vec<harness_api::FsEntry>, String>>,
    ) {
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(Err("offline; files are unavailable".into())));
            return;
        };
        if !client.supports(harness_api::Feature::FileList) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(
                completion.send(Err(self
                    .refusal("this server does not support listing files")
                    .into())),
            );
            return;
        }
        let id = self.next_request();
        let mut settle = CallerSettlement::new(
            completion,
            Err("the file list was cancelled before dispatch".into()),
            Err("connection changed before the files were listed".into()),
        );
        self.spawn_bulk_request(id, async move {
            settle.mark_dispatched();
            let result =
                super::bounded_request(client.inspection().list_files(&directory, &path)).await;
            let completion = settle.take_sender();
            Completion::ListFiles { completion, result }
        });
    }

    /// Reads one file at a location, bounded by `max_bytes`.
    ///
    /// An oversize file is the server's error, never a truncated read.
    pub(super) fn read_file(
        &mut self,
        directory: String,
        path: String,
        max_bytes: usize,
        completion: oneshot::Sender<Result<harness_api::FsFileContent, String>>,
    ) {
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(Err("offline; files are unavailable".into())));
            return;
        };
        if !client.supports(harness_api::Feature::FileRead) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(
                completion.send(Err(self
                    .refusal("this server does not support reading files")
                    .into())),
            );
            return;
        }
        let id = self.next_request();
        let mut settle = CallerSettlement::new(
            completion,
            Err("the file read was cancelled before dispatch".into()),
            Err("connection changed before the file was read".into()),
        );
        self.spawn_bulk_request(id, async move {
            settle.mark_dispatched();
            let result =
                super::bounded_request(client.inspection().read_file(&directory, &path, max_bytes))
                    .await;
            let completion = settle.take_sender();
            Completion::ReadFile { completion, result }
        });
    }

    /// Reads the unbounded text for one tool or shell row.
    pub(super) fn inspect_item(
        &mut self,
        target: &OperationTarget,
        item: &projection::TranscriptItemId,
        completion: oneshot::Sender<InspectionOutcome>,
    ) {
        let unavailable = |reason: &str| InspectionOutcome::Unavailable {
            reason: reason.into(),
        };
        let invalid = if target.session().server() != self.config.server {
            Some("item belongs to another server")
        } else if target.expected_connection() != self.connection.epoch
            || target.expected_binding() != self.binding_for(target.session())
        {
            Some("item target is stale; reselect the session")
        } else if self.conversation.view_for(target.session()).is_none() {
            // Any resident view may be inspected, displayed or not; the row
            // identity is only meaningful inside its own session's store.
            Some("item's conversation is not loaded")
        } else {
            None
        };
        if let Some(reason) = invalid {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(unavailable(reason)));
            return;
        }
        let shell_id = self
            .conversation
            .view_for(target.session())
            .and_then(|view| projection::shell_id_for_item(&view.store, target.session(), item));
        if let Some(shell_id) = shell_id {
            let Some(client) = self.connection.client.clone() else {
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(unavailable("server is offline")));
                return;
            };
            let key = (target.session().clone(), shell_id);
            self.shell.watch.insert(key.clone(), ());
            let directory = self.directory_for(&key.0);
            let epoch = self.connection.epoch;
            let requested = item.clone();
            let id = self.next_request();
            let mut settle = CallerSettlement::new(
                completion,
                InspectionOutcome::Unavailable {
                    reason: "the inspector read was cancelled before dispatch".into(),
                },
                InspectionOutcome::Unavailable {
                    reason: "connection changed before the inspector read was known".into(),
                },
            );
            self.spawn_bulk_request(id, async move {
                settle.mark_dispatched();
                let result = super::bounded_request(client.jobs().shell_output(
                    &key.0,
                    directory.as_deref(),
                    &key.1,
                    Some(0),
                    Some(SHELL_INSPECT_LIMIT),
                ))
                .await;
                let completion = settle.take_sender();
                Completion::Inspection {
                    epoch,
                    item: requested,
                    completion,
                    result,
                }
            });
            return;
        }
        let outcome = if let Some(view) = self.conversation.view_for(target.session()) {
            match projection::inspect_item(&view.store, target.session(), item) {
                Some(text) => InspectionOutcome::Content {
                    item: item.clone(),
                    text,
                    source: projection::copy::SourceCompleteness::Complete,
                    retained_bytes: None,
                },
                None => unavailable("row has no full-content contract"),
            }
        } else {
            unavailable("conversation is not loaded")
        };
        // The requester may have stopped waiting; a lost reply is not an error.
        drop(completion.send(outcome));
    }

    /// Applies a session diff and records a settled range in the shared cache.
    pub(super) fn complete_session_diff(&mut self, completion: Completion) {
        match completion {
            Completion::SessionDiff {
                epoch,
                session,
                from,
                to,
                context,
                completion,
                result,
            } => {
                if epoch != self.connection.epoch {
                    // The requester may have stopped waiting; a lost reply is not an error.
                    drop(completion.send(DiffOutcome::Unavailable {
                        reason: "diff target changed".into(),
                    }));
                    return;
                }
                let outcome = match result {
                    Ok(files) => {
                        self.catalogs
                            .capabilities
                            .record(harness_api::Feature::Diff, Proof::Proven);
                        if from.is_some() {
                            if let Some(view) = self.conversation.view_for_mut(&session) {
                                view.diff_cache
                                    .remember((session, from, to, context), files.clone());
                            }
                        }
                        DiffOutcome::Loaded { files }
                    }
                    Err(error) => DiffOutcome::Unavailable {
                        reason: error.message,
                    },
                };
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(outcome));
            }
            _ => unreachable!("complete_session_diff received another completion"),
        }
    }

    /// Applies a bounded inspector read.
    pub(super) fn complete_inspection(&mut self, completion: Completion) {
        match completion {
            Completion::Inspection {
                epoch,
                item,
                completion,
                result,
            } => {
                if epoch != self.connection.epoch {
                    // The requester may have stopped waiting; a lost reply is not an error.
                    drop(completion.send(InspectionOutcome::Unavailable {
                        reason: "shell output target changed".into(),
                    }));
                    return;
                }
                let outcome = match result {
                    Ok(page) => {
                        use projection::copy::SourceCompleteness;
                        // The server's loss outranks this client's bound:
                        // reading further could never make it complete.
                        let source = if page.truncated {
                            SourceCompleteness::ServerTruncated
                        } else if page.size > page.cursor {
                            SourceCompleteness::ClientPreview
                        } else {
                            SourceCompleteness::Complete
                        };
                        InspectionOutcome::Content {
                            item,
                            text: page.text,
                            source,
                            retained_bytes: Some(page.size),
                        }
                    }
                    Err(error) => InspectionOutcome::Unavailable {
                        reason: error.message,
                    },
                };
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(outcome));
            }
            _ => unreachable!("complete_inspection received another completion"),
        }
    }
}
