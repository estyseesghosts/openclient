//! Skill file reads and activation for one session.

use super::location_catalogs::CatalogKind;
use super::{Actor, CallerSettlement, Completion};
use crate::commands::CommandOutcome;
use crate::commands::SkillWriteOutcome;
use identity::OperationTarget;
use tokio::sync::oneshot;

impl Actor {
    /// Reads one file of a published skill, bounded by `max_bytes`.
    pub(super) fn skill_file(
        &mut self,
        directory: String,
        skill: String,
        path: String,
        max_bytes: usize,
        completion: oneshot::Sender<Result<harness_api::FsFileContent, String>>,
    ) {
        if !self.supports(harness_api::Feature::SkillFiles) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(
                completion.send(Err(self
                    .refusal("this server does not support skill files")
                    .into())),
            );
            return;
        }
        if path.is_empty() {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(Err("a skill file needs a path".into())));
            return;
        }
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(Err("offline; the skill file cannot be read".into())));
            return;
        };
        let epoch = self.connection.epoch;
        let id = self.next_request();
        let mut settle = CallerSettlement::new(
            completion,
            Err("the skill file read was cancelled before dispatch".into()),
            Err("connection changed before the skill file was read".into()),
        );
        self.spawn_bulk_request(id, async move {
            settle.mark_dispatched();
            let result = super::bounded_request(
                client
                    .catalogs()
                    .skill_file(&directory, &skill, &path, max_bytes),
            )
            .await;
            let completion = settle.take_sender();
            Completion::SkillFile {
                epoch,
                completion,
                result,
            }
        });
    }

    /// Activates one published skill in a session.
    pub(super) fn activate_skill(
        &mut self,
        target: OperationTarget,
        skill: String,
        resume: Option<bool>,
        completion: oneshot::Sender<CommandOutcome>,
    ) {
        let refused = |reason: &str| CommandOutcome::NotAdmitted {
            reason: reason.into(),
        };
        if target.session().server() != self.config.server {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(refused("skill target belongs to another server")));
            return;
        }
        if !self.target_is_current(&target) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(refused("skill target is stale; reselect the session")));
            return;
        }
        if let Some(block) = self.feature_block(&target, harness_api::Feature::SkillActivation) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(refused(block.message())));
            return;
        }
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(refused("offline; the skill was not activated")));
            return;
        };
        let location = self.location_of(target.session()).unwrap_or_default();
        let epoch = self.connection.epoch;
        let id = self.next_request();
        let mut settle = CallerSettlement::new(
            completion,
            refused("the skill activation was cancelled before dispatch"),
            CommandOutcome::Unknown {
                reason: "connection changed before the activation was known".into(),
            },
        );
        self.spawn_bulk_request(id, async move {
            settle.mark_dispatched();
            let result =
                super::bounded_request(client.management().activate_skill(&target, &skill, resume))
                    .await;
            let completion = settle.take_sender();
            Completion::SkillActivation {
                epoch,
                location,
                completion,
                result,
            }
        });
    }

    /// Enables or disables one published skill at a location.
    pub(super) fn set_skill_enabled(
        &mut self,
        directory: String,
        selector: harness_api::SkillSelector,
        enabled: bool,
        completion: oneshot::Sender<SkillWriteOutcome>,
    ) {
        let refused = |reason: &str| SkillWriteOutcome::NotAdmitted {
            reason: reason.into(),
        };
        if !self.supports(harness_api::Feature::SkillConfigWrite) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(refused(
                self.refusal("this server does not support skill configuration writes"),
            )));
            return;
        }
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(refused("offline; the skill was not changed")));
            return;
        };
        let epoch = self.connection.epoch;
        let id = self.next_request();
        let mut settle = CallerSettlement::new(
            completion,
            refused("the skill change was cancelled before dispatch"),
            SkillWriteOutcome::Unknown {
                reason: "connection changed before the skill change was known".into(),
            },
        );
        self.spawn_bulk_request(id, async move {
            settle.mark_dispatched();
            let result = super::bounded_request(
                client
                    .catalogs()
                    .set_skill_enabled(&directory, &selector, enabled),
            )
            .await
            .map(Some);
            let completion = settle.take_sender();
            Completion::SkillWrite {
                epoch,
                location: directory,
                subject: "skill configuration".into(),
                completion,
                result,
            }
        });
    }

    /// Replaces the extra roots searched for skills at a location.
    ///
    /// An empty list is sent as an empty list: it clears the roots instead of
    /// leaving them unchanged.
    pub(super) fn set_skill_extra_roots(
        &mut self,
        directory: String,
        roots: Vec<String>,
        completion: oneshot::Sender<SkillWriteOutcome>,
    ) {
        let refused = |reason: &str| SkillWriteOutcome::NotAdmitted {
            reason: reason.into(),
        };
        if !self.supports(harness_api::Feature::SkillExtraRoots) {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(refused(
                self.refusal("this server does not support skill extra roots"),
            )));
            return;
        }
        let Some(client) = self.connection.client.clone() else {
            // The requester may have stopped waiting; a lost reply is not an error.
            drop(completion.send(refused("offline; the extra roots were not changed")));
            return;
        };
        let epoch = self.connection.epoch;
        let id = self.next_request();
        let mut settle = CallerSettlement::new(
            completion,
            refused("the extra-roots change was cancelled before dispatch"),
            SkillWriteOutcome::Unknown {
                reason: "connection changed before the extra-roots change was known".into(),
            },
        );
        self.spawn_bulk_request(id, async move {
            settle.mark_dispatched();
            let result =
                super::bounded_request(client.catalogs().set_skill_extra_roots(&directory, &roots))
                    .await
                    .map(|()| None);
            let completion = settle.take_sender();
            Completion::SkillWrite {
                epoch,
                location: directory,
                subject: "skill extra roots".into(),
                completion,
                result,
            }
        });
    }

    /// Applies one skill file read to its requester.
    pub(super) fn complete_skill_file(&mut self, completion: Completion) {
        let Completion::SkillFile {
            epoch,
            completion,
            result,
        } = completion
        else {
            return;
        };
        let outcome = if epoch != self.connection.epoch {
            Err("connection changed before the skill file was read".into())
        } else {
            result.map_err(|error| error.message)
        };
        // The requester may have stopped waiting; a lost reply is not an error.
        drop(completion.send(outcome));
    }

    /// Reports one activation and re-reads the skills catalog it may change.
    pub(super) fn complete_skill_activation(&mut self, completion: Completion) {
        let Completion::SkillActivation {
            epoch,
            location,
            completion,
            result,
        } = completion
        else {
            return;
        };
        let outcome = if epoch != self.connection.epoch {
            CommandOutcome::Unknown {
                reason: "connection changed before the activation was known".into(),
            }
        } else {
            match result {
                Ok(()) => {
                    self.connection.last_error = None;
                    if !location.is_empty() {
                        let entry = self.catalogs.locations.entry(&location);
                        entry.invalidate(CatalogKind::Skills);
                        self.refresh_catalog(CatalogKind::Skills, location);
                    }
                    CommandOutcome::Succeeded
                }
                Err(error) => {
                    self.connection.last_error = Some(error.message.clone());
                    CommandOutcome::Rejected {
                        reason: error.message,
                    }
                }
            }
        };
        // The requester may have stopped waiting; a lost reply is not an error.
        drop(completion.send(outcome));
        self.publish();
    }

    /// Reports one skill configuration write and re-reads the skills catalog
    /// it changed.
    pub(super) fn complete_skill_write(&mut self, completion: Completion) {
        let Completion::SkillWrite {
            epoch,
            location,
            subject,
            completion,
            result,
        } = completion
        else {
            return;
        };
        let outcome = if epoch != self.connection.epoch {
            SkillWriteOutcome::Unknown {
                reason: "connection changed before the skill change was known".into(),
            }
        } else {
            match result {
                Ok(config) => {
                    self.connection.last_error = None;
                    let entry = self.catalogs.locations.entry(&location);
                    entry.invalidate(CatalogKind::Skills);
                    self.refresh_catalog(CatalogKind::Skills, location);
                    SkillWriteOutcome::Applied { config }
                }
                Err(error) => {
                    self.connection.last_error = Some(error.message.clone());
                    SkillWriteOutcome::Rejected {
                        reason: format!("{subject}: {}", error.message),
                    }
                }
            }
        };
        // The requester may have stopped waiting; a lost reply is not an error.
        drop(completion.send(outcome));
        self.publish();
    }
}
