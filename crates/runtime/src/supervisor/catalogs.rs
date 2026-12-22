//! Catalog refresh and agent/model switching completions.

use super::location_catalogs::CatalogKind;
use super::{Actor, CallerSettlement, Completion, Input};
use crate::snapshot::CatalogStatus;
use crate::snapshot::Proof;
use harness_api::BackendError;
use harness_api::ModelRef;
use identity::OperationTarget;
use identity::SessionKey;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::sync::oneshot;

impl Actor {
    pub(super) async fn refresh(&mut self, inputs: &mut mpsc::Receiver<Input>) {
        // Revert doubt is cleared only when a session-list read succeeds
        // (see the Sessions completion in sessions.rs); a refresh that
        // cannot read must keep blocking further revert steps.
        if self.connection.client.is_none() {
            self.connect();
            return;
        }
        self.refresh_sessions();
        self.reconcile_compactions();
        if let Some(active) = self.sessions.active_key.clone() {
            self.reload_active(inputs).await;
            self.request_goal(active.clone());
            self.request_jobs(active.clone());
            if let Some(client) = self.connection.client.clone() {
                self.spawn_pending(client, active);
            }
        }
        // Forms filed under a location (an MCP elicitation) are not owned by
        // the open session. Query every location the catalog knows about; a
        // list for one location can never remove another location's forms.
        if let Some(client) = self.connection.client.clone() {
            self.spawn_location_pending(&client);
        }
        // A Reload can change every catalog, not only the displayed location's.
        for kind in [
            CatalogKind::Models,
            CatalogKind::Agents,
            CatalogKind::Commands,
            CatalogKind::Mcp,
            CatalogKind::Skills,
        ] {
            self.refresh_catalog_kind(kind);
        }
        self.refresh_mcp();
        self.publish();
    }

    /// The displayed session's location, used only for compatibility copies.
    pub(super) fn active_location(&self) -> Option<String> {
        let active = self.sessions.active_key.as_ref()?;
        self.sessions
            .all
            .iter()
            .find(|summary| &summary.key == active)
            .map(|summary| summary.location.clone())
    }

    /// The location a session belongs to, from the catalog.
    pub(super) fn location_of(&self, session: &SessionKey) -> Option<String> {
        self.sessions
            .all
            .iter()
            .find(|summary| &summary.key == session)
            .map(|summary| summary.location.clone())
    }

    /// Copies the active location's cached catalogs into the compatibility
    /// fields. A location with no loaded catalog shows nothing rather than
    /// the previous project's list.
    pub(super) fn sync_active_catalogs(&mut self) {
        let entry = self
            .active_location()
            .and_then(|location| self.catalogs.locations.get(&location));
        let models: Arc<[harness_api::ModelInfo]> =
            entry.map_or_else(|| Arc::from(Vec::new()), |entry| entry.models.items.clone());
        let agents: Arc<[harness_api::AgentInfo]> =
            entry.map_or_else(|| Arc::from(Vec::new()), |entry| entry.agents.items.clone());
        let commands: Arc<[harness_api::CommandInfo]> = entry.map_or_else(
            || Arc::from(Vec::new()),
            |entry| entry.commands.items.clone(),
        );
        let mcp: Arc<[harness_api::McpServerInfo]> =
            entry.map_or_else(|| Arc::from(Vec::new()), |entry| entry.mcp.items.clone());
        let mcp_loaded = entry.is_some_and(|entry| entry.mcp.status == CatalogStatus::Loaded);
        if !models.is_empty() {
            self.catalogs
                .capabilities
                .record(harness_api::Feature::Models, Proof::Proven);
        }
        if !agents.is_empty() {
            self.catalogs
                .capabilities
                .record(harness_api::Feature::Agents, Proof::Proven);
        }
        if !commands.is_empty() {
            self.catalogs
                .capabilities
                .record(harness_api::Feature::Commands, Proof::Proven);
        }
        if mcp_loaded {
            self.catalogs
                .capabilities
                .record(harness_api::Feature::Mcp, Proof::Proven);
        }
        self.catalogs.models = models;
        self.catalogs.agents = agents;
        self.catalogs.commands = commands;
        if mcp.as_ref() != self.catalogs.mcp_servers.as_ref() {
            self.catalogs.mcp_servers = mcp;
            self.apply_mcp_to_projection();
        }
    }

    /// Fetches the chat model catalog for one location.
    pub(super) fn refresh_models(&mut self, location: String) {
        self.refresh_catalog(CatalogKind::Models, location);
    }

    /// Fetches the agent catalog for one location.
    pub(super) fn refresh_agents(&mut self, location: String) {
        self.refresh_catalog(CatalogKind::Agents, location);
    }

    /// Fetches the named-command catalog for one location.
    pub(super) fn refresh_commands(&mut self, location: String) {
        self.refresh_catalog(CatalogKind::Commands, location);
    }

    /// Fetches the skill catalog for one location.
    pub(super) fn refresh_skills(&mut self, location: String) {
        self.refresh_catalog(CatalogKind::Skills, location);
    }

    /// Fetches MCP server names for the active location so tool prefixes are
    /// only attributed to a server that location actually reports.
    pub(super) fn refresh_mcp(&mut self) {
        if let Some(location) = self.active_location() {
            self.refresh_catalog(CatalogKind::Mcp, location);
        }
    }

    /// Requests every catalog for one location. Cached, loaded and in-flight
    /// catalogs are not read again.
    pub(super) fn load_location_catalogs(&mut self, location: &str) {
        for kind in [
            CatalogKind::Models,
            CatalogKind::Agents,
            CatalogKind::Commands,
            CatalogKind::Mcp,
            CatalogKind::Skills,
        ] {
            self.refresh_catalog(kind, location.to_owned());
        }
    }

    /// Requests every catalog for every cached location. Used after a
    /// reconnect, where every slot was forgotten, so switching projects does
    /// not show a stale or unloaded catalog.
    pub(super) fn refresh_cached_catalogs(&mut self) {
        for location in self.catalogs.locations.cached_locations() {
            self.load_location_catalogs(&location);
        }
    }

    /// Re-reads one catalog kind for every cached location after the server
    /// reported it changed. A read already in flight coalesces: its slot
    /// records one follow-up instead of a second request.
    pub(super) fn refresh_catalog_kind(&mut self, kind: CatalogKind) {
        for location in self.catalogs.locations.invalidate(kind) {
            self.refresh_catalog(kind, location);
        }
        self.publish();
    }

    pub(super) fn refresh_catalog(&mut self, kind: CatalogKind, location: String) {
        if !self.supports(match kind {
            CatalogKind::Models => harness_api::Feature::Models,
            CatalogKind::Agents => harness_api::Feature::Agents,
            CatalogKind::Commands => harness_api::Feature::Commands,
            CatalogKind::Mcp => harness_api::Feature::Mcp,
            CatalogKind::Skills => harness_api::Feature::Skills,
        }) {
            return;
        }
        self.sync_active_catalogs();
        let Some(client) = self.connection.client.clone() else {
            return;
        };
        let (in_flight, status) = {
            let entry = self.catalogs.locations.entry(&location);
            match kind {
                CatalogKind::Models => (entry.models.in_flight, entry.models.status.clone()),
                CatalogKind::Agents => (entry.agents.in_flight, entry.agents.status.clone()),
                CatalogKind::Commands => (entry.commands.in_flight, entry.commands.status.clone()),
                CatalogKind::Mcp => (entry.mcp.in_flight, entry.mcp.status.clone()),
                CatalogKind::Skills => (entry.skills.in_flight, entry.skills.status.clone()),
            }
        };
        if in_flight || status == CatalogStatus::Loaded {
            return;
        }
        let epoch = self.connection.epoch;
        let id = self.next_request();
        let entry = self.catalogs.locations.entry(&location);
        match kind {
            CatalogKind::Models => entry.models.begin(id),
            CatalogKind::Agents => entry.agents.begin(id),
            CatalogKind::Commands => entry.commands.begin(id),
            CatalogKind::Mcp => entry.mcp.begin(id),
            CatalogKind::Skills => entry.skills.begin(id),
        }
        let budget = self.catalogs.refresh_budget.clone();
        match kind {
            CatalogKind::Models => self.spawn_bulk_request(id, async move {
                let _permit = budget
                    .acquire()
                    .await
                    .expect("catalog refresh budget never closes");
                let result = super::bounded_request(client.catalogs().models(&location)).await;
                Completion::Models {
                    epoch,
                    location,
                    result,
                }
            }),
            CatalogKind::Agents => self.spawn_bulk_request(id, async move {
                let _permit = budget
                    .acquire()
                    .await
                    .expect("catalog refresh budget never closes");
                let result = super::bounded_request(client.catalogs().agents(&location)).await;
                Completion::Agents {
                    epoch,
                    location,
                    result,
                }
            }),
            CatalogKind::Commands => self.spawn_bulk_request(id, async move {
                let _permit = budget
                    .acquire()
                    .await
                    .expect("catalog refresh budget never closes");
                let result = super::bounded_request(client.catalogs().commands(&location)).await;
                Completion::CommandsCatalog {
                    epoch,
                    location,
                    result,
                }
            }),
            CatalogKind::Mcp => self.spawn_bulk_request(id, async move {
                let _permit = budget
                    .acquire()
                    .await
                    .expect("catalog refresh budget never closes");
                let result = super::bounded_request(client.catalogs().mcp_servers(&location)).await;
                Completion::McpCatalog {
                    epoch,
                    location,
                    result,
                }
            }),
            CatalogKind::Skills => self.spawn_bulk_request(id, async move {
                let _permit = budget
                    .acquire()
                    .await
                    .expect("catalog refresh budget never closes");
                let result = super::bounded_request(client.catalogs().skills(&location)).await;
                Completion::SkillsCatalog {
                    epoch,
                    location,
                    result,
                }
            }),
        }
    }

    pub(super) fn switch_agent(
        &mut self,
        target: OperationTarget,
        agent: String,
        completion: oneshot::Sender<Result<(), String>>,
    ) {
        if target.session().server() != self.config.server {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(Err("agent target belongs to another server".into())));
            return;
        }
        if let Some(block) = self.feature_block(&target, harness_api::Feature::AgentSelection) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(Err(block.message().to_owned())));
            return;
        }
        let agents = match self.target_catalog(&target, "agent", |entry| &entry.agents) {
            Ok(agents) => agents,
            Err(reason) => {
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(Err(reason)));
                return;
            }
        };
        if !agents.iter().any(|info| {
            info.id == agent
                && !info.hidden
                && matches!(
                    info.mode,
                    harness_api::AgentMode::Primary | harness_api::AgentMode::All
                )
        }) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(Err(
                "the agent is not selectable in this session's location catalog".into(),
            )));
            return;
        }
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(Err("offline; the agent was not changed".into())));
            return;
        };
        let epoch = self.connection.epoch;
        let session = target.session().clone();
        let id = self.next_request();
        let Some(slot) = self.admit_scenario() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(Err(
                "the local control queue is full; the agent was not changed".into(),
            )));
            return;
        };
        let mut settle = CallerSettlement::new(
            completion,
            Err("the agent switch was cancelled before dispatch".into()),
            Err("connection changed before the agent switch was known".into()),
        );
        self.spawn_scenario_request(id, slot, async move {
            settle.mark_dispatched();
            let result =
                super::bounded_request(client.management().switch_agent(&target, &agent)).await;
            let completion = settle.take_sender();
            Completion::SwitchAgent {
                epoch,
                session,
                agent,
                completion,
                result,
            }
        });
    }

    pub(super) fn session_action(
        &mut self,
        target: OperationTarget,
        action: crate::commands::SessionAction,
        completion: oneshot::Sender<Result<(), String>>,
    ) {
        if target.session().server() != self.config.server {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(Err("action target belongs to another server".into())));
            return;
        }
        if let Some(block) = self.feature_block(&target, action.feature()) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(Err(block.message().to_owned())));
            return;
        }
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(Err("offline; the session was not changed".into())));
            return;
        };
        let epoch = self.connection.epoch;
        let id = self.next_request();
        let Some(slot) = self.admit_scenario() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(Err(
                "the local control queue is full; the session was not changed".into(),
            )));
            return;
        };
        let mut settle = CallerSettlement::new(
            completion,
            Err("the session change was cancelled before dispatch".into()),
            Err("connection changed before the session change was known".into()),
        );
        self.spawn_scenario_request(id, slot, async move {
            settle.mark_dispatched();
            let result = match action {
                crate::commands::SessionAction::UndoFileChanges { turns } => {
                    super::bounded_request(client.management().undo_file_changes(&target, turns))
                        .await
                }
                crate::commands::SessionAction::RedoFileChanges => {
                    super::bounded_request(client.management().redo_file_changes(&target)).await
                }
                crate::commands::SessionAction::SetPermissionMode(mode) => {
                    super::bounded_request(client.management().set_permission_mode(&target, mode))
                        .await
                }
                crate::commands::SessionAction::SetPermissionPolicy(policy) => {
                    super::bounded_request(
                        client.management().set_permission_policy(&target, policy),
                    )
                    .await
                }
            };
            let completion = settle.take_sender();
            Completion::SessionAction {
                epoch,
                completion,
                result,
            }
        });
    }

    pub(super) fn switch_model(
        &mut self,
        target: OperationTarget,
        model: ModelRef,
        completion: oneshot::Sender<Result<(), String>>,
    ) {
        if target.session().server() != self.config.server {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(Err("model target belongs to another server".into())));
            return;
        }
        if let Some(block) = self.feature_block(&target, harness_api::Feature::ModelSelection) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(Err(block.message().to_owned())));
            return;
        }
        let models = match self.target_catalog(&target, "model", |entry| &entry.models) {
            Ok(models) => models,
            Err(reason) => {
                // The requester may have stopped waiting; a lost reply is not an error.
                drop(completion.send(Err(reason)));
                return;
            }
        };
        if harness_api::check_model(&model, Some(&models)).is_err() {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(Err(
                "the model is not selectable in this session's location catalog".into(),
            )));
            return;
        }
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(Err("offline; the model was not changed".into())));
            return;
        };
        let epoch = self.connection.epoch;
        let id = self.next_request();
        let Some(slot) = self.admit_scenario() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(Err(
                "the local control queue is full; the model was not changed".into(),
            )));
            return;
        };
        let mut settle = CallerSettlement::new(
            completion,
            Err("the model switch was cancelled before dispatch".into()),
            Err("connection changed before the model switch was known".into()),
        );
        self.spawn_scenario_request(id, slot, async move {
            settle.mark_dispatched();
            let result =
                super::bounded_request(client.management().switch_model(&target, &model)).await;
            let completion = settle.take_sender();
            Completion::SwitchModel {
                epoch,
                completion,
                result,
            }
        });
    }

    /// Applies a model, agent or command catalog result to its own location.
    ///
    /// Results from a replaced connection are discarded; the replacement has
    /// already marked every catalog unread.
    pub(super) fn complete_catalogs(&mut self, completion: Completion) {
        let message = |error: BackendError| error.message;
        match completion {
            Completion::Models {
                epoch,
                location,
                result,
            } => {
                if epoch != self.connection.epoch {
                    return;
                }
                let again = {
                    let slot = &mut self.catalogs.locations.entry(&location).models;
                    slot.finish(result.map_err(message));
                    slot.take_refresh_again()
                };
                if again {
                    self.catalogs
                        .locations
                        .entry(&location)
                        .invalidate(CatalogKind::Models);
                    self.refresh_catalog(CatalogKind::Models, location);
                }
            }
            Completion::Agents {
                epoch,
                location,
                result,
            } => {
                if epoch != self.connection.epoch {
                    return;
                }
                let again = {
                    let slot = &mut self.catalogs.locations.entry(&location).agents;
                    slot.finish(result.map_err(message));
                    slot.take_refresh_again()
                };
                if again {
                    self.catalogs
                        .locations
                        .entry(&location)
                        .invalidate(CatalogKind::Agents);
                    self.refresh_catalog(CatalogKind::Agents, location);
                }
            }
            Completion::CommandsCatalog {
                epoch,
                location,
                result,
            } => {
                if epoch != self.connection.epoch {
                    return;
                }
                let again = {
                    let slot = &mut self.catalogs.locations.entry(&location).commands;
                    slot.finish(result.map_err(message));
                    slot.take_refresh_again()
                };
                if again {
                    self.catalogs
                        .locations
                        .entry(&location)
                        .invalidate(CatalogKind::Commands);
                    self.refresh_catalog(CatalogKind::Commands, location);
                }
            }
            _ => unreachable!("complete_catalogs received another completion"),
        }
        self.sync_active_catalogs();
        self.publish();
    }

    /// Applies one MCP server list to its own location.
    pub(super) fn complete_mcp_catalog(
        &mut self,
        epoch: identity::ConnectionEpoch,
        location: &str,
        result: Result<Vec<harness_api::McpServerInfo>, BackendError>,
    ) {
        if epoch != self.connection.epoch {
            return;
        }
        let again = {
            let slot = &mut self.catalogs.locations.entry(location).mcp;
            slot.finish(result.map_err(|error| error.message));
            slot.take_refresh_again()
        };
        if again {
            self.catalogs
                .locations
                .entry(location)
                .invalidate(CatalogKind::Mcp);
            self.refresh_catalog(CatalogKind::Mcp, location.to_owned());
        }
        self.sync_active_catalogs();
        self.publish();
    }

    /// Applies one skill catalog to its own location.
    pub(super) fn complete_skills_catalog(
        &mut self,
        epoch: identity::ConnectionEpoch,
        location: &str,
        result: Result<Vec<harness_api::SkillSummary>, BackendError>,
    ) {
        if epoch != self.connection.epoch {
            return;
        }
        let again = {
            let slot = &mut self.catalogs.locations.entry(location).skills;
            slot.finish(result.map_err(|error| error.message));
            slot.take_refresh_again()
        };
        if again {
            self.catalogs
                .locations
                .entry(location)
                .invalidate(CatalogKind::Skills);
            self.refresh_catalog(CatalogKind::Skills, location.to_owned());
        }
        self.publish();
    }

    /// Applies an agent or model switch.
    pub(super) fn complete_switch(&mut self, completion: Completion) {
        match completion {
            Completion::SwitchAgent {
                epoch,
                session,
                agent,
                completion,
                result,
            } => {
                if epoch != self.connection.epoch {
                    // The requester may have stopped waiting; a lost reply is not an error.
                    drop(completion.send(Err("connection changed before the agent switch".into())));
                    return;
                }
                match result {
                    Ok(()) => {
                        if let Some(summary) = self
                            .sessions
                            .all
                            .iter_mut()
                            .find(|summary| summary.key == session)
                        {
                            summary.agent = Some(agent);
                        }
                        self.sessions.shared = self.sessions.all.clone().into();
                        self.publication.sessions_revision =
                            self.publication.sessions_revision.wrapping_add(1);
                        self.connection.last_error = None;
                        // The requester may have stopped waiting; a lost reply is not an error.
                        drop(completion.send(Ok(())));
                        self.refresh_sessions();
                    }
                    Err(error) => {
                        self.connection.last_error = Some(error.message.clone());
                        // The requester may have stopped waiting; a lost reply is not an error.
                        drop(completion.send(Err(error.message)));
                    }
                }
                self.publish();
            }
            Completion::SessionAction {
                epoch,
                completion,
                result,
            } => {
                if epoch != self.connection.epoch {
                    // The requester may have stopped waiting; a lost reply is not an error.
                    drop(
                        completion.send(Err("connection changed before the session change".into())),
                    );
                    return;
                }
                match result {
                    Ok(()) => {
                        self.connection.last_error = None;
                        // The requester may have stopped waiting; a lost reply is not an error.
                        drop(completion.send(Ok(())));
                        // The harness reports the new mode through the session record.
                        self.refresh_sessions();
                    }
                    Err(error) => {
                        self.connection.last_error = Some(error.message.clone());
                        // The requester may have stopped waiting; a lost reply is not an error.
                        drop(completion.send(Err(error.message)));
                    }
                }
                self.publish();
            }
            Completion::SwitchModel {
                epoch,
                completion,
                result,
                ..
            } => {
                if epoch != self.connection.epoch {
                    // The requester may have stopped waiting; a lost reply is not an error.
                    drop(completion.send(Err("connection changed before the model switch".into())));
                    return;
                }
                match result {
                    Ok(()) => {
                        // The backend only recorded the selection: the model
                        // in effect is what the next status frame reports, so
                        // the summary is re-read instead of being set here.
                        self.connection.last_error = None;
                        // The requester may have stopped waiting; a lost reply is not an error.
                        drop(completion.send(Ok(())));
                        self.refresh_sessions();
                    }
                    Err(error) => {
                        self.connection.last_error = Some(error.message.clone());
                        // The requester may have stopped waiting; a lost reply is not an error.
                        drop(completion.send(Err(error.message)));
                    }
                }
                self.publish();
            }
            _ => unreachable!("complete_switch received another completion"),
        }
    }
}

impl Actor {
    /// The loaded catalog of the target session's own location.
    ///
    /// A catalog that is unread, loading or failed is refused rather than
    /// substituted by another location's list; the read is started so a
    /// retry can succeed.
    fn target_catalog<T>(
        &mut self,
        target: &OperationTarget,
        kind: &str,
        slot: impl Fn(&super::location_catalogs::Entry) -> &super::location_catalogs::Slot<T>,
    ) -> Result<Arc<[T]>, String> {
        let Some(location) = self.location_of(target.session()) else {
            return Err("the session is not in the catalog".into());
        };
        self.location_catalog(&location, kind, slot)
    }

    /// One catalog of a location when it is loaded; otherwise starts its
    /// read and says it is not loaded yet.
    pub(super) fn location_catalog<T>(
        &mut self,
        location: &str,
        kind: &str,
        slot: impl Fn(&super::location_catalogs::Entry) -> &super::location_catalogs::Slot<T>,
    ) -> Result<Arc<[T]>, String> {
        let loaded = self
            .catalogs
            .locations
            .get(location)
            .map(&slot)
            .filter(|slot| slot.status == CatalogStatus::Loaded)
            .map(|slot| slot.items.clone());
        if let Some(items) = loaded {
            return Ok(items);
        }
        self.load_location_catalogs(location);
        Err(format!(
            "the {kind} list for this location is not loaded yet"
        ))
    }
}
