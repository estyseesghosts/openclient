use std::collections::BTreeMap;
use std::collections::BTreeSet;

use crate::validation::prepare_form_answer;
use crate::InteractionError;

use harness_api::FormAnswer;
use harness_api::FormInfo;
use harness_api::PermissionReply;
use harness_api::PermissionRequest;
use identity::BindingRevision;
use identity::ConnectionEpoch;
use identity::FormId;
use identity::LocationKey;
use identity::LocationTarget;
use identity::OperationTarget;
use identity::PermissionId;
use identity::ServerId;
use identity::SessionKey;

/// Whether cached interaction data is known to match server truth.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Freshness {
    /// Observed from a current authoritative response or event.
    Current,
    /// Cached from an older generation; must not be answered.
    Stale,
}

/// Qualified permission request identity.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct PermissionKey {
    session: SessionKey,
    id: PermissionId,
}

impl PermissionKey {
    /// Creates a qualified request identity.
    #[must_use]
    pub const fn new(session: SessionKey, id: PermissionId) -> Self {
        Self { session, id }
    }

    /// Owning session.
    #[must_use]
    pub const fn session(&self) -> &SessionKey {
        &self.session
    }

    /// Upstream request identifier.
    #[must_use]
    pub const fn id(&self) -> &PermissionId {
        &self.id
    }
}

/// Qualified form identity.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct FormKey {
    session: SessionKey,
    id: FormId,
}

impl FormKey {
    /// Creates a qualified form identity.
    #[must_use]
    pub const fn new(session: SessionKey, id: FormId) -> Self {
        Self { session, id }
    }

    /// Owning session.
    #[must_use]
    pub const fn session(&self) -> &SessionKey {
        &self.session
    }

    /// Upstream form identifier.
    #[must_use]
    pub const fn id(&self) -> &FormId {
        &self.id
    }
}

/// Qualified identity of a location-owned form.
///
/// The wire reports these under the literal session id `global`, but they
/// belong to a project location and must never be stored as a fake session.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct LocationFormKey {
    server: ServerId,
    directory: LocationKey,
    id: FormId,
}

impl LocationFormKey {
    /// Creates a qualified location-form identity.
    #[must_use]
    pub const fn new(server: ServerId, directory: LocationKey, id: FormId) -> Self {
        Self {
            server,
            directory,
            id,
        }
    }

    /// Owning server.
    #[must_use]
    pub const fn server(&self) -> ServerId {
        self.server
    }

    /// Owning location in the server's spelling.
    #[must_use]
    pub const fn directory(&self) -> &LocationKey {
        &self.directory
    }

    /// Upstream form identifier.
    #[must_use]
    pub const fn id(&self) -> &FormId {
        &self.id
    }
}

/// A pending location-owned form plus the observations it was formed under.
///
/// All-public fields are a deliberate record-literal convention in this
/// workspace (the same choice as ServerProfile in storage-redb), so this
/// struct intentionally carries no non_exhaustive attribute.
#[derive(Clone, Debug)]
pub struct PendingLocationForm {
    /// Full form as reported by the server.
    pub form: FormInfo,
    /// Connection generation that produced this record.
    pub epoch: ConnectionEpoch,
    /// Freshness.
    pub freshness: Freshness,
    /// Whether an answer or cancellation is awaiting acknowledgement.
    pub answering: bool,
    /// Instance generation.
    pub generation: u64,
}

/// A pending permission request plus the observations it was formed under.
#[derive(Clone, Debug)]
/// All-public fields are a deliberate record-literal convention here; see
/// PendingLocationForm.
pub struct PendingPermission {
    /// Full request as reported by the server.
    pub request: PermissionRequest,
    /// Connection generation that produced this record.
    pub epoch: ConnectionEpoch,
    /// Binding revision observed with the record.
    pub binding: BindingRevision,
    /// Freshness.
    pub freshness: Freshness,
    /// Whether an answer has been submitted and is awaiting acknowledgement.
    pub answering: bool,
    /// Instance generation. A new value is assigned whenever the request is
    /// replaced by different content, so a late reply cannot settle or modify a
    /// newer request that reused the same upstream identifier.
    pub generation: u64,
}

/// A pending form plus the observations it was formed under.
#[derive(Clone, Debug)]
/// All-public fields are a deliberate record-literal convention here; see
/// PendingLocationForm.
pub struct PendingForm {
    /// Full form as reported by the server.
    pub form: FormInfo,
    /// Connection generation that produced this record.
    pub epoch: ConnectionEpoch,
    /// Binding revision observed with the record.
    pub binding: BindingRevision,
    /// Freshness.
    pub freshness: Freshness,
    /// Whether an answer has been submitted and is awaiting acknowledgement.
    pub answering: bool,
    /// Instance generation. A new value is assigned whenever the form is
    /// replaced by different content, so a late reply cannot settle or modify a
    /// newer form that reused the same upstream identifier.
    pub generation: u64,
}

/// A permission answer ready to dispatch.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PermissionReplyTicket {
    /// Revalidated target.
    pub target: OperationTarget,
    /// Request identifier.
    pub request_id: PermissionId,
    /// Chosen reply.
    pub reply: PermissionReply,
    /// Instance generation observed when the answer was reserved.
    pub generation: u64,
}

/// A location-form answer ready to dispatch.
#[derive(Clone, Debug, PartialEq)]
pub struct LocationFormReplyTicket {
    /// Revalidated target.
    pub target: LocationTarget,
    /// Form identifier.
    pub form_id: FormId,
    /// Validated answer.
    pub answer: FormAnswer,
    /// Instance generation observed when the answer was reserved.
    pub generation: u64,
}

/// A location-form cancellation ready to dispatch.
#[derive(Clone, Debug, PartialEq)]
pub struct LocationFormCancelTicket {
    /// Revalidated target.
    pub target: LocationTarget,
    /// Form identifier.
    pub form_id: FormId,
    /// Instance generation observed when the cancellation was reserved.
    pub generation: u64,
}

/// A session-form cancellation ready to dispatch.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FormCancelTicket {
    /// Revalidated target.
    pub target: OperationTarget,
    /// Form identifier.
    pub form_id: FormId,
    /// Instance generation observed when the cancellation was reserved.
    pub generation: u64,
}

/// A form answer ready to dispatch.
#[derive(Clone, Debug, PartialEq)]
pub struct FormReplyTicket {
    /// Revalidated target.
    pub target: OperationTarget,
    /// Form identifier.
    pub form_id: FormId,
    /// Validated answer.
    pub answer: FormAnswer,
    /// Instance generation observed when the answer was reserved.
    pub generation: u64,
}

/// All pending interactions across servers.
#[derive(Debug, Default)]
pub struct InteractionStore {
    permissions: BTreeMap<PermissionKey, PendingPermission>,
    forms: BTreeMap<FormKey, PendingForm>,
    location_forms: BTreeMap<LocationFormKey, PendingLocationForm>,
    /// Presentation dismissals, keyed by the exact instance generation. They
    /// never remove, answer or settle a request.
    dismissed_permissions: BTreeSet<(PermissionKey, u64)>,
    dismissed_forms: BTreeSet<(FormKey, u64)>,
    dismissed_location_forms: BTreeSet<(LocationFormKey, u64)>,
    revision: u64,
    /// Monotonic instance counter for pending records. Independent of
    /// `revision` so an unrelated refresh does not invalidate in-flight replies.
    next_generation: u64,
}

impl InteractionStore {
    /// Creates an empty store.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Monotonic revision bumped whenever visible pending input changes.
    #[must_use]
    pub const fn revision(&self) -> u64 {
        self.revision
    }

    fn touch(&mut self) {
        self.revision = self.revision.wrapping_add(1);
    }

    fn next_generation(&mut self) -> u64 {
        self.next_generation = self.next_generation.wrapping_add(1);
        self.next_generation
    }

    /// Marks one current permission dismissed for presentation only.
    ///
    /// The request stays pending and answerable; dismissal is not a reply, and
    /// cancelling it locally is never sent to the server.
    pub fn dismiss_permission(&mut self, key: &PermissionKey) -> bool {
        let Some(pending) = self.permissions.get(key) else {
            return false;
        };
        let inserted = self
            .dismissed_permissions
            .insert((key.clone(), pending.generation));
        if inserted {
            self.touch();
        }
        inserted
    }

    /// Makes a dismissed permission visible again. An explicit reopen ignores
    /// an earlier dismissal.
    pub fn reopen_permission(&mut self, key: &PermissionKey) -> bool {
        let Some(pending) = self.permissions.get(key) else {
            return false;
        };
        let removed = self
            .dismissed_permissions
            .remove(&(key.clone(), pending.generation));
        if removed {
            self.touch();
        }
        removed
    }

    /// Whether this exact permission instance is currently dismissed.
    #[must_use]
    pub fn permission_dismissed(&self, key: &PermissionKey) -> bool {
        self.permissions.get(key).is_some_and(|pending| {
            self.dismissed_permissions
                .contains(&(key.clone(), pending.generation))
        })
    }

    /// Marks one current form dismissed for presentation only.
    pub fn dismiss_form(&mut self, key: &FormKey) -> bool {
        let Some(pending) = self.forms.get(key) else {
            return false;
        };
        let inserted = self
            .dismissed_forms
            .insert((key.clone(), pending.generation));
        if inserted {
            self.touch();
        }
        inserted
    }

    /// Makes a dismissed form visible again.
    pub fn reopen_form(&mut self, key: &FormKey) -> bool {
        let Some(pending) = self.forms.get(key) else {
            return false;
        };
        let removed = self
            .dismissed_forms
            .remove(&(key.clone(), pending.generation));
        if removed {
            self.touch();
        }
        removed
    }

    /// Whether this exact form instance is currently dismissed.
    #[must_use]
    pub fn form_dismissed(&self, key: &FormKey) -> bool {
        self.forms.get(key).is_some_and(|pending| {
            self.dismissed_forms
                .contains(&(key.clone(), pending.generation))
        })
    }

    /// Marks one current location form dismissed for presentation only.
    pub fn dismiss_location_form(&mut self, key: &LocationFormKey) -> bool {
        let Some(pending) = self.location_forms.get(key) else {
            return false;
        };
        let inserted = self
            .dismissed_location_forms
            .insert((key.clone(), pending.generation));
        if inserted {
            self.touch();
        }
        inserted
    }

    /// Makes a dismissed location form visible again.
    pub fn reopen_location_form(&mut self, key: &LocationFormKey) -> bool {
        let Some(pending) = self.location_forms.get(key) else {
            return false;
        };
        let removed = self
            .dismissed_location_forms
            .remove(&(key.clone(), pending.generation));
        if removed {
            self.touch();
        }
        removed
    }

    /// Whether this exact location-form instance is currently dismissed.
    #[must_use]
    pub fn location_form_dismissed(&self, key: &LocationFormKey) -> bool {
        self.location_forms.get(key).is_some_and(|pending| {
            self.dismissed_location_forms
                .contains(&(key.clone(), pending.generation))
        })
    }

    /// Pending records the reader has not dismissed, across all categories.
    #[must_use]
    pub fn attention_count(&self) -> usize {
        let permissions = self
            .permissions
            .iter()
            .filter(|(key, pending)| {
                !self
                    .dismissed_permissions
                    .contains(&((*key).clone(), pending.generation))
            })
            .count();
        let forms = self
            .forms
            .iter()
            .filter(|(key, pending)| {
                !self
                    .dismissed_forms
                    .contains(&((*key).clone(), pending.generation))
            })
            .count();
        let location_forms = self
            .location_forms
            .iter()
            .filter(|(key, pending)| {
                !self
                    .dismissed_location_forms
                    .contains(&((*key).clone(), pending.generation))
            })
            .count();
        permissions + forms + location_forms
    }

    /// Records or refreshes a permission.
    ///
    /// A refresh with identical content under the same observations keeps the
    /// existing instance generation and in-flight marker. Different content, or
    /// a new epoch/binding, is a replacement: it receives a fresh generation so
    /// a late reply to the old instance cannot settle the new one.
    ///
    /// # Errors
    ///
    /// Returns [`InteractionError::WrongSession`] if the request's session id differs from `session`.
    ///
    /// # Panics
    ///
    /// Panics only if the entry that the `is_some_and` check just confirmed is missing on the next lookup, which the code between them rules out.
    pub fn upsert_permission(
        &mut self,
        session: SessionKey,
        epoch: ConnectionEpoch,
        binding: BindingRevision,
        request: PermissionRequest,
    ) -> Result<PermissionKey, InteractionError> {
        if request.session_id != *session.session() {
            return Err(InteractionError::WrongSession);
        }
        let key = PermissionKey::new(session, request.id.clone());
        let same_instance = self.permissions.get(&key).is_some_and(|existing| {
            existing.request == request
                && existing.epoch == epoch
                && existing.binding == binding
                && existing.freshness == Freshness::Current
        });
        let (generation, answering) = if same_instance {
            let existing = self.permissions.get(&key).expect("checked present");
            (existing.generation, existing.answering)
        } else {
            (self.next_generation(), false)
        };
        if !same_instance {
            self.dismissed_permissions
                .retain(|(dismissed_key, _)| dismissed_key != &key);
        }
        self.permissions.insert(
            key.clone(),
            PendingPermission {
                request,
                epoch,
                binding,
                freshness: Freshness::Current,
                answering,
                generation,
            },
        );
        if !same_instance {
            self.touch();
        }
        Ok(key)
    }

    /// Records or refreshes a form.
    ///
    /// See [`Self::upsert_permission`] for the instance-generation rule.
    ///
    /// # Errors
    ///
    /// Returns [`InteractionError::WrongSession`] if the form's session id differs from `session`.
    ///
    /// # Panics
    ///
    /// Panics only if the entry that the `is_some_and` check just confirmed is missing on the next lookup, which the code between them rules out.
    pub fn upsert_form(
        &mut self,
        session: SessionKey,
        epoch: ConnectionEpoch,
        binding: BindingRevision,
        form: FormInfo,
    ) -> Result<FormKey, InteractionError> {
        if form.session_id != *session.session() {
            return Err(InteractionError::WrongSession);
        }
        let key = FormKey::new(session, form.id.clone());
        let same_instance = self.forms.get(&key).is_some_and(|existing| {
            existing.form == form
                && existing.epoch == epoch
                && existing.binding == binding
                && existing.freshness == Freshness::Current
        });
        let (generation, answering) = if same_instance {
            let existing = self.forms.get(&key).expect("checked present");
            (existing.generation, existing.answering)
        } else {
            (self.next_generation(), false)
        };
        if !same_instance {
            self.dismissed_forms
                .retain(|(dismissed_key, _)| dismissed_key != &key);
        }
        self.forms.insert(
            key.clone(),
            PendingForm {
                form,
                epoch,
                binding,
                freshness: Freshness::Current,
                answering,
                generation,
            },
        );
        if !same_instance {
            self.touch();
        }
        Ok(key)
    }

    /// Removes a permission after an authoritative reply/cancellation.
    pub fn remove_permission(&mut self, key: &PermissionKey) -> Option<PendingPermission> {
        let removed = self.permissions.remove(key);
        if let Some(pending) = &removed {
            self.dismissed_permissions
                .remove(&(key.clone(), pending.generation));
            self.touch();
        }
        removed
    }

    /// Removes a form after an authoritative reply/cancellation.
    pub fn remove_form(&mut self, key: &FormKey) -> Option<PendingForm> {
        let removed = self.forms.remove(key);
        if let Some(pending) = &removed {
            self.dismissed_forms
                .remove(&(key.clone(), pending.generation));
            self.touch();
        }
        removed
    }

    /// Removes a permission only when it is still the instance the answer was
    /// reserved against. A newer request that reused the identifier is
    /// untouched, so a stale reply can never settle it.
    pub fn remove_permission_if(
        &mut self,
        key: &PermissionKey,
        generation: u64,
    ) -> Option<PendingPermission> {
        let matches = self
            .permissions
            .get(key)
            .is_some_and(|pending| pending.generation == generation);
        if matches {
            self.remove_permission(key)
        } else {
            None
        }
    }

    /// Removes a form only when it is still the instance the answer was
    /// reserved against.
    pub fn remove_form_if(&mut self, key: &FormKey, generation: u64) -> Option<PendingForm> {
        let matches = self
            .forms
            .get(key)
            .is_some_and(|pending| pending.generation == generation);
        if matches {
            self.remove_form(key)
        } else {
            None
        }
    }

    /// Drops settled permissions for one session.
    ///
    /// Call this only after a successful authoritative list. `keep` contains
    /// the requests the server still reports; other sessions are untouched, so
    /// identical request IDs on another server cannot be removed here.
    pub fn retain_permissions(&mut self, session: &SessionKey, keep: &[PermissionId]) {
        let before = self.permissions.len();
        self.permissions
            .retain(|key, _| key.session() != session || keep.contains(key.id()));
        if self.permissions.len() != before {
            let current = &self.permissions;
            self.dismissed_permissions.retain(|(key, generation)| {
                current
                    .get(key)
                    .is_some_and(|pending| pending.generation == *generation)
            });
            self.touch();
        }
    }

    /// Drops settled forms for one session after a successful authoritative
    /// list.
    pub fn retain_forms(&mut self, session: &SessionKey, keep: &[FormId]) {
        let before = self.forms.len();
        self.forms
            .retain(|key, _| key.session() != session || keep.contains(key.id()));
        if self.forms.len() != before {
            let current = &self.forms;
            self.dismissed_forms.retain(|(key, generation)| {
                current
                    .get(key)
                    .is_some_and(|pending| pending.generation == *generation)
            });
            self.touch();
        }
    }

    /// Records or refreshes a location-owned form.
    ///
    /// # Panics
    ///
    /// Panics only if the entry that the `is_some_and` check just confirmed is missing on the next lookup, which the code between them rules out.
    pub fn upsert_location_form(
        &mut self,
        server: ServerId,
        directory: LocationKey,
        epoch: ConnectionEpoch,
        form: FormInfo,
    ) -> LocationFormKey {
        let key = LocationFormKey::new(server, directory, form.id.clone());
        let same_instance = self.location_forms.get(&key).is_some_and(|existing| {
            existing.form == form
                && existing.epoch == epoch
                && existing.freshness == Freshness::Current
        });
        let (generation, answering) = if same_instance {
            let existing = self.location_forms.get(&key).expect("checked present");
            (existing.generation, existing.answering)
        } else {
            (self.next_generation(), false)
        };
        if !same_instance {
            self.dismissed_location_forms
                .retain(|(dismissed_key, _)| dismissed_key != &key);
        }
        self.location_forms.insert(
            key.clone(),
            PendingLocationForm {
                form,
                epoch,
                freshness: Freshness::Current,
                answering,
                generation,
            },
        );
        if !same_instance {
            self.touch();
        }
        key
    }

    /// Drops settled location forms for one directory after an authoritative
    /// list. Other locations are untouched.
    pub fn retain_location_forms(
        &mut self,
        server: ServerId,
        directory: &LocationKey,
        keep: &[FormId],
    ) {
        let before = self.location_forms.len();
        self.location_forms.retain(|key, _| {
            key.server() != server || key.directory() != directory || keep.contains(key.id())
        });
        if self.location_forms.len() != before {
            let current = &self.location_forms;
            self.dismissed_location_forms.retain(|(key, generation)| {
                current
                    .get(key)
                    .is_some_and(|pending| pending.generation == *generation)
            });
            self.touch();
        }
    }

    /// Every pending location form.
    pub fn location_forms(&self) -> impl Iterator<Item = (&LocationFormKey, &PendingLocationForm)> {
        self.location_forms.iter()
    }

    /// One pending location form.
    #[must_use]
    pub fn location_form(&self, key: &LocationFormKey) -> Option<&PendingLocationForm> {
        self.location_forms.get(key)
    }

    /// Revalidates a location target, validates the answer and reserves
    /// dispatch.
    ///
    /// # Errors
    ///
    /// Returns [`InteractionError::NotFound`] if no form is recorded under `key`, [`InteractionError::WrongSession`] if `target` names another server or directory, [`InteractionError::StaleTarget`] if the target's epoch no longer matches, [`InteractionError::Stale`] if the form is not current, [`InteractionError::AlreadyAnswering`] if an answer is in flight, or the validation error for an answer that does not fit the form.
    pub fn begin_location_form_answer(
        &mut self,
        key: &LocationFormKey,
        target: &LocationTarget,
        answer: FormAnswer,
    ) -> Result<LocationFormReplyTicket, InteractionError> {
        let pending = self
            .location_forms
            .get_mut(key)
            .ok_or(InteractionError::NotFound)?;
        validate_location_target(target, key, pending.epoch)?;
        if pending.freshness != Freshness::Current {
            return Err(InteractionError::Stale);
        }
        if pending.answering {
            return Err(InteractionError::AlreadyAnswering);
        }
        let answer = prepare_form_answer(&pending.form.fields, answer)?;
        pending.answering = true;
        let generation = pending.generation;
        self.touch();
        Ok(LocationFormReplyTicket {
            target: target.clone(),
            form_id: key.id().clone(),
            answer,
            generation,
        })
    }

    /// Reserves cancellation of a current location form.
    ///
    /// # Errors
    ///
    /// Returns [`InteractionError::NotFound`] if no form is recorded under `key`, [`InteractionError::WrongSession`] if `target` names another server or directory, [`InteractionError::StaleTarget`] if the target's epoch no longer matches, [`InteractionError::Stale`] if the form is not current, or [`InteractionError::AlreadyAnswering`] if an answer is in flight.
    pub fn begin_location_form_cancel(
        &mut self,
        key: &LocationFormKey,
        target: &LocationTarget,
    ) -> Result<LocationFormCancelTicket, InteractionError> {
        let pending = self
            .location_forms
            .get_mut(key)
            .ok_or(InteractionError::NotFound)?;
        validate_location_target(target, key, pending.epoch)?;
        if pending.freshness != Freshness::Current {
            return Err(InteractionError::Stale);
        }
        if pending.answering {
            return Err(InteractionError::AlreadyAnswering);
        }
        pending.answering = true;
        let generation = pending.generation;
        self.touch();
        Ok(LocationFormCancelTicket {
            target: target.clone(),
            form_id: key.id().clone(),
            generation,
        })
    }

    /// Clears the in-flight marker after a failed location-form answer or
    /// cancellation.
    pub fn location_form_answer_failed(&mut self, key: &LocationFormKey) {
        if let Some(pending) = self.location_forms.get_mut(key) {
            if pending.answering {
                pending.answering = false;
                self.touch();
            }
        }
    }

    /// Clears the in-flight marker only on the reserved instance.
    pub fn location_form_answer_failed_if(&mut self, key: &LocationFormKey, generation: u64) {
        let matches = self
            .location_forms
            .get(key)
            .is_some_and(|pending| pending.generation == generation && pending.answering);
        if matches {
            self.location_form_answer_failed(key);
        }
    }

    /// Removes a location form only when it is still the reserved instance.
    pub fn remove_location_form_if(
        &mut self,
        key: &LocationFormKey,
        generation: u64,
    ) -> Option<PendingLocationForm> {
        let matches = self
            .location_forms
            .get(key)
            .is_some_and(|pending| pending.generation == generation);
        if matches {
            let removed = self.location_forms.remove(key);
            if let Some(pending) = &removed {
                self.dismissed_location_forms
                    .remove(&(key.clone(), pending.generation));
                self.touch();
            }
            removed
        } else {
            None
        }
    }

    /// Revalidates and reserves cancellation of a session-owned form.
    ///
    /// # Errors
    ///
    /// Returns [`InteractionError::NotFound`] if no form is recorded under `key`, [`InteractionError::Stale`] if the form is not current, or [`InteractionError::AlreadyAnswering`] if an answer is in flight.
    pub fn begin_form_cancel(
        &mut self,
        key: &FormKey,
        target: &OperationTarget,
    ) -> Result<FormCancelTicket, InteractionError> {
        let pending = self.forms.get_mut(key).ok_or(InteractionError::NotFound)?;
        validate_target(target, key.session(), pending.epoch, pending.binding)?;
        if pending.freshness != Freshness::Current {
            return Err(InteractionError::Stale);
        }
        if pending.answering {
            return Err(InteractionError::AlreadyAnswering);
        }
        pending.answering = true;
        let generation = pending.generation;
        self.touch();
        Ok(FormCancelTicket {
            target: target.clone(),
            form_id: key.id().clone(),
            generation,
        })
    }

    /// Marks every interaction owned by one connection generation stale.
    ///
    /// Stale records remain visible as "unconfirmed" but cannot be answered.
    pub fn mark_epoch_stale(&mut self, epoch: ConnectionEpoch) {
        let mut changed = false;
        for permission in self.permissions.values_mut() {
            if permission.epoch == epoch {
                changed |= permission.freshness != Freshness::Stale || permission.answering;
                permission.freshness = Freshness::Stale;
                permission.answering = false;
            }
        }
        for form in self.forms.values_mut() {
            if form.epoch == epoch {
                changed |= form.freshness != Freshness::Stale || form.answering;
                form.freshness = Freshness::Stale;
                form.answering = false;
            }
        }
        for form in self.location_forms.values_mut() {
            if form.epoch == epoch {
                changed |= form.freshness != Freshness::Stale || form.answering;
                form.freshness = Freshness::Stale;
                form.answering = false;
            }
        }
        if changed {
            self.touch();
        }
    }

    /// Marks every interaction owned by one session stale.
    ///
    /// A session move changes only that session's project/location binding.
    /// Sibling sessions on the same connection keep valid actions, so this is
    /// deliberately narrower than [`Self::mark_epoch_stale`].
    pub fn mark_session_stale(&mut self, session: &SessionKey) {
        let mut changed = false;
        for (key, permission) in &mut self.permissions {
            if key.session() == session {
                changed |= permission.freshness != Freshness::Stale || permission.answering;
                permission.freshness = Freshness::Stale;
                permission.answering = false;
            }
        }
        for (key, form) in &mut self.forms {
            if key.session() == session {
                changed |= form.freshness != Freshness::Stale || form.answering;
                form.freshness = Freshness::Stale;
                form.answering = false;
            }
        }
        if changed {
            self.touch();
        }
    }

    /// Looks up a permission.
    #[must_use]
    pub fn permission(&self, key: &PermissionKey) -> Option<&PendingPermission> {
        self.permissions.get(key)
    }

    /// Looks up a form.
    #[must_use]
    pub fn form(&self, key: &FormKey) -> Option<&PendingForm> {
        self.forms.get(key)
    }

    /// Iterates all pending permissions in qualified order.
    pub fn permissions(&self) -> impl Iterator<Item = (&PermissionKey, &PendingPermission)> {
        self.permissions.iter()
    }

    /// Iterates all pending forms in qualified order.
    pub fn forms(&self) -> impl Iterator<Item = (&FormKey, &PendingForm)> {
        self.forms.iter()
    }

    /// Number of unified "needs input" records.
    #[must_use]
    pub fn len(&self) -> usize {
        self.permissions.len() + self.forms.len() + self.location_forms.len()
    }

    /// Whether the unified inbox is empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.permissions.is_empty() && self.forms.is_empty() && self.location_forms.is_empty()
    }

    /// Revalidates a target and reserves a permission answer.
    ///
    /// This is the only path that produces a dispatchable answer. It refuses
    /// stale records, a different epoch, a moved binding and duplicate taps.
    ///
    /// # Errors
    ///
    /// Returns [`InteractionError::NotFound`] if no permission is recorded under `key`, [`InteractionError::WrongSession`] or [`InteractionError::StaleTarget`] if `target` does not match the permission's session, epoch, or binding, [`InteractionError::Stale`] if the permission is not current, [`InteractionError::AlreadyAnswering`] if an answer is in flight, or [`InteractionError::UnsupportedReply`] if the request does not offer `reply`.
    pub fn begin_permission_answer(
        &mut self,
        key: &PermissionKey,
        target: &OperationTarget,
        reply: PermissionReply,
    ) -> Result<PermissionReplyTicket, InteractionError> {
        let pending = self
            .permissions
            .get_mut(key)
            .ok_or(InteractionError::NotFound)?;
        validate_target(target, key.session(), pending.epoch, pending.binding)?;
        if pending.freshness != Freshness::Current {
            return Err(InteractionError::Stale);
        }
        if pending.answering {
            return Err(InteractionError::AlreadyAnswering);
        }
        if !pending.request.decisions.contains(&reply) {
            return Err(InteractionError::UnsupportedReply);
        }
        pending.answering = true;
        let generation = pending.generation;
        self.touch();
        Ok(PermissionReplyTicket {
            target: target.clone(),
            request_id: key.id().clone(),
            reply,
            generation,
        })
    }

    /// Marks a failed permission answer as no longer in flight so the user can
    /// retry after a refresh. Admission is never assumed.
    pub fn permission_answer_failed(&mut self, key: &PermissionKey) {
        if let Some(pending) = self.permissions.get_mut(key) {
            if pending.answering {
                pending.answering = false;
                self.touch();
            }
        }
    }

    /// Clears the in-flight marker only on the instance the answer was reserved
    /// against, so a late failure cannot unlock a newer request.
    pub fn permission_answer_failed_if(&mut self, key: &PermissionKey, generation: u64) {
        let matches = self
            .permissions
            .get(key)
            .is_some_and(|pending| pending.generation == generation && pending.answering);
        if matches {
            self.permission_answer_failed(key);
        }
    }

    /// Revalidates a target, validates the form answer and reserves dispatch.
    ///
    /// # Errors
    ///
    /// Returns [`InteractionError::NotFound`] if no form is recorded under `key`, [`InteractionError::WrongSession`] or [`InteractionError::StaleTarget`] if `target` does not match the form's session, epoch, or binding, [`InteractionError::Stale`] if the form is not current, [`InteractionError::AlreadyAnswering`] if an answer is in flight, or the validation error for an answer that does not fit the form.
    pub fn begin_form_answer(
        &mut self,
        key: &FormKey,
        target: &OperationTarget,
        answer: FormAnswer,
    ) -> Result<FormReplyTicket, InteractionError> {
        let pending = self.forms.get_mut(key).ok_or(InteractionError::NotFound)?;
        validate_target(target, key.session(), pending.epoch, pending.binding)?;
        if pending.freshness != Freshness::Current {
            return Err(InteractionError::Stale);
        }
        if pending.answering {
            return Err(InteractionError::AlreadyAnswering);
        }
        let answer = prepare_form_answer(&pending.form.fields, answer)?;
        pending.answering = true;
        let generation = pending.generation;
        self.touch();
        Ok(FormReplyTicket {
            target: target.clone(),
            form_id: key.id().clone(),
            answer,
            generation,
        })
    }

    /// Clears the in-flight marker after a failed form submission.
    pub fn form_answer_failed(&mut self, key: &FormKey) {
        if let Some(pending) = self.forms.get_mut(key) {
            if pending.answering {
                pending.answering = false;
                self.touch();
            }
        }
    }

    /// Clears the in-flight marker only on the instance the answer was reserved
    /// against, so a late failure cannot unlock a newer form.
    pub fn form_answer_failed_if(&mut self, key: &FormKey, generation: u64) {
        let matches = self
            .forms
            .get(key)
            .is_some_and(|pending| pending.generation == generation && pending.answering);
        if matches {
            self.form_answer_failed(key);
        }
    }
}

fn validate_target(
    target: &OperationTarget,
    session: &SessionKey,
    epoch: ConnectionEpoch,
    binding: BindingRevision,
) -> Result<(), InteractionError> {
    if target.session() != session {
        return Err(InteractionError::WrongSession);
    }
    if !target.is_current(binding, epoch) {
        return Err(InteractionError::StaleTarget);
    }
    Ok(())
}

fn validate_location_target(
    target: &LocationTarget,
    key: &LocationFormKey,
    epoch: ConnectionEpoch,
) -> Result<(), InteractionError> {
    if target.server() != key.server() || target.directory() != key.directory() {
        return Err(InteractionError::WrongSession);
    }
    if !target.is_current(epoch) {
        return Err(InteractionError::StaleTarget);
    }
    Ok(())
}

#[cfg(test)]
mod generation_prune_tests {
    use super::InteractionStore;
    use harness_api::PermissionReply;
    use harness_api::PermissionRequest;
    use identity::BindingRevision;
    use identity::ConnectionEpoch;
    use identity::LocationKey;
    use identity::PermissionId;
    use identity::ServerId;
    use identity::SessionId;
    use identity::SessionKey;

    fn permission() -> PermissionRequest {
        PermissionRequest {
            id: PermissionId::try_new("per_1").expect("permission id"),
            session_id: SessionId::try_new("ses_1").expect("session id"),
            action: "bash".into(),
            resources: Vec::new(),
            save: Vec::new(),
            message: None,
            decisions: vec![PermissionReply::Once],
            remember_scope: None,
        }
    }

    #[test]
    fn a_superseding_upsert_prunes_the_old_generation_dismissal() {
        let server = ServerId::new();
        let key = SessionKey::new(server, SessionId::try_new("ses_1").expect("session id"));
        let epoch = ConnectionEpoch::new(1);
        let binding = BindingRevision::new(1);
        let mut store = InteractionStore::new();
        let pending = store
            .upsert_permission(key.clone(), epoch, binding, permission())
            .expect("upsert");
        assert!(store.dismiss_permission(&pending));
        assert_eq!(store.dismissed_permissions.len(), 1);

        let mut replacement = permission();
        replacement.action = "edit".into();
        store
            .upsert_permission(key, epoch, binding, replacement)
            .expect("replacement upsert");
        assert!(
            store.dismissed_permissions.is_empty(),
            "the superseded generation dismissal must be pruned, not leaked"
        );

        // Location forms prune the same way on replacement.
        let directory = LocationKey::try_new("/srv/repo").expect("location");
        let form = harness_api::FormInfo {
            id: identity::FormId::try_new("frm_1").expect("form id"),
            session_id: SessionId::try_new("global").expect("session id"),
            title: "One".into(),
            fields: Vec::new(),
        };
        let location = store.upsert_location_form(server, directory.clone(), epoch, form.clone());
        assert!(store.dismiss_location_form(&location));
        let mut changed = form;
        changed.title = "Two".into();
        store.upsert_location_form(server, directory, epoch, changed);
        assert!(store.dismissed_location_forms.is_empty());
    }
}
