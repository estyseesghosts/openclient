//! Connection-scoped capability decisions for read-only routes.
//!
//! A route is not "unsupported" merely because the local client does not call
//! it, and a `404` is not automatically a missing route: it can name a missing
//! resource under a route that exists. This module classifies one observation
//! from a specific server, connection epoch and (where the wire contract
//! requires one) location. An observation from another scope is never reused.
//!
//! Capability decisions never probe a mutation by executing it. Only read-only
//! route evidence is classified here.

use identity::ConnectionEpoch;
use identity::LocationKey;
use identity::ServerId;

use crate::ApiErrorKind;
use crate::Operation;
use crate::PINNED_UPSTREAM_VERSION;

/// Operation IDs added by the v2.6.5 pin. They are absent from a v2.4.4
/// server even though the local client may declare them.
const V265_ADDED_OPERATIONS: &[&str] = &[
    "experimental.automation.run",
    "experimental.automation.update",
    "experimental.generate.speech",
    "experimental.generate.transcription",
    "experimental.location.scratch",
    "experimental.machine.file.list",
    "experimental.machine.file.read",
    "experimental.machine.file.ticket",
    "experimental.mcp.app.call",
    "experimental.mcp.app.resource",
    "experimental.secret.list",
    "experimental.secret.remove",
    "experimental.secret.set",
    "experimental.session.asset",
    "experimental.session.contextRaw",
    "experimental.session.contextUsage",
];

/// Operation IDs added by the v2.4.4 pin. They are absent from a v2.4.3
/// server even though the local client may declare them.
const V244_ADDED_OPERATIONS: &[&str] = &[
    "experimental.blob.content",
    "experimental.blob.create",
    "experimental.blob.list",
    "experimental.blob.remove",
    "experimental.blob.update",
    "experimental.machine.update",
];

/// Operation IDs added by the v2.4.3 pin. They are absent from a v2.3.0 server
/// even though the local client may declare them.
const V243_ADDED_OPERATIONS: &[&str] = &[
    "experimental.browser.tunnel",
    "experimental.flag.get",
    "experimental.job.cancel",
    "experimental.machine.add",
    "experimental.machine.link",
    "experimental.machine.list",
    "experimental.machine.remove",
    "experimental.push.device.register",
    "experimental.push.device.remove",
    "experimental.push.device.session.remove",
    "experimental.push.device.session.set",
    "experimental.push.device.update",
    "experimental.push.get",
    "experimental.push.session.remove",
    "experimental.push.session.set",
    "experimental.push.settings.set",
    "experimental.skill.file",
    "experimental.space.reset",
    "experimental.space.subscribe",
    "experimental.space.sync",
    "experimental.space.unsubscribe",
    "experimental.space.write",
];

/// Routes whose wire contract requires a validated location before a read can
/// be interpreted. A missing location is an indeterminate decision, not a
/// refusal of the route. Audited against the pin: `project.list`
/// (optional `archived` only) and `worktree.list` (required `projectID`)
/// take no location, so they are deliberately absent here.
const LOCATION_SCOPED_OPERATIONS: &[&str] = &[
    "location.get",
    "fs.find",
    "fs.list",
    "fs.read",
    "reference.list",
    "model.list",
    "agent.list",
    "provider.list",
    "command.list",
    "mcp.list",
    "skill.list",
    "experimental.skill.file",
    "form.list",
    "permission.request.list",
    "shell.list",
    "experimental.usage.limits",
    "experimental.automation.list",
];

/// The server generation in which an observation is valid.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CapabilityScope {
    /// Server the observation came from.
    pub server: ServerId,
    /// Connection epoch of that server; a reconnect invalidates the observation.
    pub epoch: ConnectionEpoch,
    /// Location required by the route, when the wire contract requires one.
    pub location: Option<LocationKey>,
}

impl CapabilityScope {
    /// Captures the scope before a read is dispatched.
    #[must_use]
    pub fn new(server: ServerId, epoch: ConnectionEpoch, location: Option<LocationKey>) -> Self {
        Self {
            server,
            epoch,
            location,
        }
    }

    /// Whether an observation may be applied to this scope.
    #[must_use]
    pub fn contains(&self, observed: &Self) -> bool {
        self.server == observed.server
            && self.epoch == observed.epoch
            && self.location == observed.location
    }
}

/// A bounded failure description derived from a typed transport outcome.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RouteObservation {
    /// HTTP status, when a response was received.
    pub status: u16,
    /// Semantic class from the shared error taxonomy.
    pub kind: ApiErrorKind,
    /// Server error tag, when one was present. Never the server message.
    pub wire_tag: Option<String>,
}

/// Evidence collected for one read-only route at one scope.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CapabilityObservation {
    /// Scope captured before dispatch.
    pub scope: CapabilityScope,
    /// Explicit server build version, when `/api/info` was verified.
    pub version: Option<String>,
    /// Failure returned by the route; `None` means the read succeeded.
    pub failure: Option<RouteObservation>,
}

/// A capability decision for one route in one scope.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Capability {
    /// The route answered successfully at this scope.
    Supported,
    /// The server demonstrably lacks the route at this version and scope.
    RouteAbsent,
    /// The route exists but the addressed resource does not.
    MissingResource,
    /// The credential is valid but not permitted for this scope.
    Unauthorized,
    /// The experiment exists but is disabled on this server.
    DisabledExperiment,
    /// The evidence cannot decide: wrong scope, unknown version or a transport
    /// failure that never reached the route.
    Indeterminate,
}

/// Whether a known route is declared by a known server version.
///
/// A route is known when the local client declares it or when a schema delta
/// records it as added. `None` means there is no verified version evidence, or
/// the identifier is unknown, so no decision about route absence may be made.
/// Absence from the local `OPERATIONS` list does **not** mean a route is absent
/// from the pinned contract.
#[must_use]
pub fn declared_in(version: &str, operation_id: &str) -> Option<bool> {
    let added_in_v243 = V243_ADDED_OPERATIONS.contains(&operation_id);
    let added_in_v244 = V244_ADDED_OPERATIONS.contains(&operation_id);
    let added_in_v265 = V265_ADDED_OPERATIONS.contains(&operation_id);
    let added = added_in_v243 || added_in_v244 || added_in_v265;
    if !added && Operation::find(operation_id).is_none() {
        return None;
    }
    match version {
        "2.6.5" => Some(true),
        "2.4.4" => Some(!added_in_v265),
        "2.4.3" => Some(!added_in_v244 && !added_in_v265),
        "2.3.0" => Some(!added),
        _ => None,
    }
}

/// Classifies a read-only route observation against the current scope.
///
/// A stale observation, a location-scoped route without a location, or a
/// failure without version evidence yields [`Capability::Indeterminate`]. A
/// mutation is never classified here.
#[must_use]
pub fn classify_read(
    operation_id: &str,
    current: &CapabilityScope,
    observation: &CapabilityObservation,
) -> Capability {
    if !current.contains(&observation.scope) {
        return Capability::Indeterminate;
    }
    if LOCATION_SCOPED_OPERATIONS.contains(&operation_id) && current.location.is_none() {
        return Capability::Indeterminate;
    }
    let Some(failure) = &observation.failure else {
        return Capability::Supported;
    };
    match failure.kind {
        ApiErrorKind::Unauthorized | ApiErrorKind::Forbidden => Capability::Unauthorized,
        ApiErrorKind::Transport
        | ApiErrorKind::Decode
        | ApiErrorKind::Timeout
        | ApiErrorKind::Cancelled
        | ApiErrorKind::ServerFailure
        | ApiErrorKind::Busy
        | ApiErrorKind::Conflict
        | ApiErrorKind::Incompatible
        | ApiErrorKind::NotFound
        | ApiErrorKind::InvalidRequest
        | ApiErrorKind::Unknown => {
            classify_from_status(operation_id, failure, observation.version.as_deref())
        }
    }
}

fn classify_from_status(
    operation_id: &str,
    failure: &RouteObservation,
    version: Option<&str>,
) -> Capability {
    let disabled = failure
        .wire_tag
        .as_deref()
        .is_some_and(|tag| tag.eq_ignore_ascii_case("ExperimentDisabled"));
    if disabled {
        return Capability::DisabledExperiment;
    }
    if failure.status != 404 {
        return Capability::Indeterminate;
    }
    let Some(version) = version else {
        return Capability::Indeterminate;
    };
    match declared_in(version, operation_id) {
        Some(false) => Capability::RouteAbsent,
        Some(true) => Capability::MissingResource,
        None => Capability::Indeterminate,
    }
}

/// The active pin's protocol package version, re-exported for consumers that
/// need to record version evidence with an observation.
#[must_use]
pub fn pinned_version() -> &'static str {
    PINNED_UPSTREAM_VERSION
}

#[cfg(test)]
mod tests {
    use identity::LocationKey;
    use identity::ServerId;

    use super::*;

    fn scope(version: &str) -> (CapabilityScope, CapabilityObservation) {
        let mut current = CapabilityScope::new(
            ServerId::new(),
            ConnectionEpoch::new(7),
            Some(LocationKey::try_new("C:/project").expect("location")),
        );
        if version == "none" {
            current.location = None;
        }
        let observation = CapabilityObservation {
            scope: current.clone(),
            version: (version != "none").then(|| version.to_owned()),
            failure: None,
        };
        (current, observation)
    }

    fn failure(status: u16, kind: ApiErrorKind, tag: Option<&str>) -> RouteObservation {
        RouteObservation {
            status,
            kind,
            wire_tag: tag.map(str::to_owned),
        }
    }

    #[test]
    fn the_active_pin_and_retained_versions_have_distinct_route_evidence() {
        assert_eq!(pinned_version(), "2.6.5");
        assert_eq!(declared_in("2.6.5", "session.prompt"), Some(true));
        for (version, declared) in [
            ("2.6.5", true),
            ("2.4.4", false),
            ("2.4.3", false),
            ("2.3.0", false),
        ] {
            assert_eq!(
                declared_in(version, "experimental.session.contextUsage"),
                Some(declared),
                "{version}"
            );
        }
        assert_eq!(declared_in("2.4.4", "experimental.blob.create"), Some(true));
        assert_eq!(
            declared_in("2.4.3", "experimental.blob.create"),
            Some(false)
        );
        assert_eq!(declared_in("2.4.3", "session.prompt"), Some(true));
        assert_eq!(declared_in("2.4.3", "experimental.job.cancel"), Some(true));
        assert_eq!(declared_in("2.3.0", "experimental.job.cancel"), Some(false));
        assert_eq!(declared_in("unknown", "session.prompt"), None);
    }

    #[test]
    fn a_404_for_a_declared_route_is_a_missing_resource() {
        let (current, mut observation) = scope("2.4.3");
        observation.failure = Some(failure(404, ApiErrorKind::NotFound, None));
        assert_eq!(
            classify_read("session.get", &current, &observation),
            Capability::MissingResource
        );
    }

    #[test]
    fn a_404_for_a_new_route_on_an_old_server_is_route_absence() {
        let (current, mut observation) = scope("2.3.0");
        observation.failure = Some(failure(404, ApiErrorKind::NotFound, None));
        assert_eq!(
            classify_read("experimental.job.cancel", &current, &observation),
            Capability::RouteAbsent
        );
    }

    #[test]
    fn an_unknown_version_never_proves_route_absence() {
        let (current, mut observation) = scope("other");
        observation.failure = Some(failure(404, ApiErrorKind::NotFound, None));
        assert_eq!(
            classify_read("experimental.job.cancel", &current, &observation),
            Capability::Indeterminate
        );
    }

    #[test]
    fn authorization_and_disabled_experiments_are_distinct() {
        let (current, mut observation) = scope("2.4.3");
        observation.failure = Some(failure(401, ApiErrorKind::Unauthorized, None));
        assert_eq!(
            classify_read("experimental.usage.limits", &current, &observation),
            Capability::Unauthorized
        );
        observation.failure = Some(failure(
            400,
            ApiErrorKind::InvalidRequest,
            Some("ExperimentDisabled"),
        ));
        assert_eq!(
            classify_read("experimental.usage.limits", &current, &observation),
            Capability::DisabledExperiment
        );
    }

    #[test]
    fn a_transport_failure_is_not_a_route_decision() {
        let (current, mut observation) = scope("2.4.3");
        observation.failure = Some(failure(0, ApiErrorKind::Transport, None));
        assert_eq!(
            classify_read("experimental.usage.limits", &current, &observation),
            Capability::Indeterminate
        );
    }

    #[test]
    fn a_stale_or_foreign_observation_is_not_reused() {
        let (current, mut observation) = scope("2.4.3");
        observation.scope.epoch = ConnectionEpoch::new(8);
        assert_eq!(
            classify_read("session.get", &current, &observation),
            Capability::Indeterminate
        );
        let (current, mut observation) = scope("2.4.3");
        observation.scope.server = ServerId::new();
        assert_eq!(
            classify_read("session.get", &current, &observation),
            Capability::Indeterminate
        );
        let (current, mut observation) = scope("2.4.3");
        observation.scope.location = Some(LocationKey::try_new("D:/other").expect("location"));
        assert_eq!(
            classify_read("session.get", &current, &observation),
            Capability::Indeterminate
        );
    }

    #[test]
    fn a_location_scoped_route_without_a_location_is_indeterminate() {
        let (current, observation) = scope("none");
        assert_eq!(
            classify_read("model.list", &current, &observation),
            Capability::Indeterminate
        );
    }

    #[test]
    fn a_location_less_404_for_project_list_is_route_evidence() {
        // GET /api/project takes only an optional `archived` flag in the
        // pin, so a location-less scope is its natural scope. It must
        // not be discarded as Indeterminate: worktree.list likewise
        // takes a required projectID, not a location.
        for operation_id in ["project.list", "worktree.list"] {
            let (mut current, mut observation) = scope("2.4.3");
            current.location = None;
            observation.scope.location = None;
            observation.failure = Some(failure(404, ApiErrorKind::NotFound, None));
            assert_eq!(
                classify_read(operation_id, &current, &observation),
                Capability::MissingResource,
                "{operation_id} 404 evidence must classify at a location-less scope"
            );
        }
    }

    #[test]
    fn a_successful_read_marks_the_route_supported() {
        let (current, observation) = scope("2.4.3");
        assert_eq!(
            classify_read("model.list", &current, &observation),
            Capability::Supported
        );
    }
}
