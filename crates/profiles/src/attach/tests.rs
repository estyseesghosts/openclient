use identity::ServerId;

use super::plan_attach;
use super::AttachRefusal;
use super::AttachRequest;
use super::AttachStep;
use super::LocalState;
use super::StartPermission;
use super::{after_probe, PriorStart};

const ALL: [StartPermission; 2] = [StartPermission::Forbidden, StartPermission::Allowed];

fn every_request() -> Vec<AttachRequest> {
    let server = ServerId::new();
    vec![
        AttachRequest::ConnectSaved {
            server,
            local: false,
        },
        AttachRequest::ConnectSaved {
            server,
            local: true,
        },
        AttachRequest::AttachUrl,
        AttachRequest::DiscoverLocal,
        AttachRequest::EnsureLocal,
        AttachRequest::RepairLocal,
    ]
}

fn every_state() -> Vec<LocalState> {
    vec![
        LocalState::Healthy,
        LocalState::NotRunning,
        LocalState::Starting,
        LocalState::Untrusted {
            reason: "another installation".to_owned(),
        },
    ]
}

fn starts(step: &AttachStep) -> bool {
    matches!(step, AttachStep::StartLocal | AttachStep::RestartLocal)
}

#[test]
fn no_start_server_never_starts_or_restarts_anything() {
    for request in every_request() {
        assert!(
            !starts(&plan_attach(&request, StartPermission::Forbidden)),
            "{request:?}"
        );
        for state in every_state() {
            for started in [PriorStart::NotAttempted, PriorStart::Attempted] {
                let step = after_probe(&request, StartPermission::Forbidden, &state, started);
                assert!(!starts(&step), "{request:?} {state:?} {started:?}");
            }
        }
    }
}

#[test]
fn a_remote_selection_never_reaches_local_start() {
    let server = ServerId::new();
    for request in [
        AttachRequest::ConnectSaved {
            server,
            local: false,
        },
        AttachRequest::AttachUrl,
    ] {
        for permission in ALL {
            assert_eq!(plan_attach(&request, permission), AttachStep::ConnectRemote);
            // Even a caller that wrongly probes local first cannot start.
            for state in every_state() {
                assert!(!starts(&after_probe(
                    &request,
                    permission,
                    &state,
                    PriorStart::NotAttempted
                )));
            }
        }
    }
}

#[test]
fn an_already_registered_healthy_service_is_attached_not_started() {
    for request in every_request() {
        for permission in ALL {
            assert_eq!(
                after_probe(
                    &request,
                    permission,
                    &LocalState::Healthy,
                    PriorStart::NotAttempted
                ),
                AttachStep::AttachLocal
            );
        }
    }
}

#[test]
fn ensure_starts_once_and_reports_a_service_that_still_does_not_answer() {
    let ensure = AttachRequest::EnsureLocal;
    assert_eq!(
        plan_attach(&ensure, StartPermission::Allowed),
        AttachStep::ProbeLocal
    );
    assert_eq!(
        after_probe(
            &ensure,
            StartPermission::Allowed,
            &LocalState::NotRunning,
            PriorStart::NotAttempted
        ),
        AttachStep::StartLocal
    );
    assert_eq!(
        after_probe(
            &ensure,
            StartPermission::Allowed,
            &LocalState::NotRunning,
            PriorStart::Attempted
        ),
        AttachStep::Refuse(AttachRefusal::StillNotRunning)
    );
    assert_eq!(
        after_probe(
            &ensure,
            StartPermission::Forbidden,
            &LocalState::NotRunning,
            PriorStart::NotAttempted
        ),
        AttachStep::Refuse(AttachRefusal::NotRunningAndStartForbidden)
    );
}

#[test]
fn plain_reconnect_of_a_saved_local_profile_never_starts_a_service() {
    // Regression for audit #155. The module contract says only EnsureLocal
    // and RepairLocal may start a process; ConnectSaved is a reconnect, so
    // a stopped service is refused rather than started, even with Allowed.
    let reconnect = AttachRequest::ConnectSaved {
        server: ServerId::new(),
        local: true,
    };
    assert_eq!(
        plan_attach(&reconnect, StartPermission::Allowed),
        AttachStep::ProbeLocal
    );
    assert_eq!(
        after_probe(
            &reconnect,
            StartPermission::Allowed,
            &LocalState::NotRunning,
            PriorStart::NotAttempted
        ),
        AttachStep::Refuse(AttachRefusal::NotRunningAndStartForbidden)
    );
    // A service another frontend is already starting is waited for, not
    // started by this reconnect either.
    assert_eq!(
        after_probe(
            &reconnect,
            StartPermission::Allowed,
            &LocalState::Starting,
            PriorStart::NotAttempted
        ),
        AttachStep::WaitAndProbe
    );
    assert_eq!(
        after_probe(
            &reconnect,
            StartPermission::Allowed,
            &LocalState::Healthy,
            PriorStart::NotAttempted
        ),
        AttachStep::AttachLocal
    );
}

#[test]
fn discovery_alone_never_starts_even_when_allowed() {
    for state in every_state() {
        assert!(!starts(&after_probe(
            &AttachRequest::DiscoverLocal,
            StartPermission::Allowed,
            &state,
            PriorStart::NotAttempted
        )));
    }
}

#[test]
fn another_frontend_starting_concurrently_is_waited_for_not_raced() {
    assert_eq!(
        after_probe(
            &AttachRequest::EnsureLocal,
            StartPermission::Allowed,
            &LocalState::Starting,
            PriorStart::NotAttempted
        ),
        AttachStep::WaitAndProbe
    );
}

#[test]
fn a_stale_or_foreign_registration_is_reported_not_started_over() {
    let untrusted = LocalState::Untrusted {
        reason: "PID 4 is not the registered PID 9".to_owned(),
    };
    for request in every_request() {
        for permission in ALL {
            assert!(matches!(
                after_probe(&request, permission, &untrusted, PriorStart::NotAttempted),
                AttachStep::Refuse(AttachRefusal::Untrusted { .. })
            ));
        }
    }
}

#[test]
fn repair_needs_permission_and_restarts_only_when_allowed() {
    assert_eq!(
        plan_attach(&AttachRequest::RepairLocal, StartPermission::Forbidden),
        AttachStep::Refuse(AttachRefusal::RepairForbidden)
    );
    assert_eq!(
        plan_attach(&AttachRequest::RepairLocal, StartPermission::Allowed),
        AttachStep::RestartLocal
    );
}
