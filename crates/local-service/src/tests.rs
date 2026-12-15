use std::path::Path;
use std::path::PathBuf;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use platform_api::LocalRegistrationSource;
use platform_api::MemorySecretStore;
use platform_api::ServiceChannel;
use profiles::AttachRefusal;
use profiles::AttachRequest;
use profiles::StartPermission;
use storage_redb::Store;
use tempfile::TempDir;

use super::attach_local;
use super::ensure::EnsureCoordinator;
use super::ensure::EnsureFailure;
use super::ensure::EnsureRunner;
use super::ensure::StartOutcome;
use super::LocalAttach;
use super::LocalAttachError;

/// Counts invocations and never runs a process.
#[derive(Default)]
struct CountingRunner {
    starts: AtomicUsize,
    restarts: AtomicUsize,
}

impl EnsureRunner for CountingRunner {
    fn start(&self, _command: &Path, _timeout: Duration) -> StartOutcome {
        self.starts.fetch_add(1, Ordering::SeqCst);
        StartOutcome::Succeeded
    }

    fn restart(&self, _command: &Path, _timeout: Duration) -> StartOutcome {
        self.restarts.fetch_add(1, Ordering::SeqCst);
        StartOutcome::Succeeded
    }
}

struct Fixture {
    directory: TempDir,
    store: Store,
    secrets: MemorySecretStore,
    coordinator: EnsureCoordinator,
    runner: Arc<CountingRunner>,
}

fn fixture() -> Fixture {
    let directory = TempDir::new().expect("temporary directory");
    let store = Store::open(&directory.path().join("profiles.redb")).expect("open");
    Fixture {
        directory,
        store,
        secrets: MemorySecretStore::new(),
        coordinator: EnsureCoordinator::new(),
        runner: Arc::new(CountingRunner::default()),
    }
}

impl Fixture {
    /// A registration path where nothing is registered.
    fn source(&self) -> LocalRegistrationSource {
        LocalRegistrationSource::new(
            ServiceChannel::Default,
            self.directory.path().join("opencode").join("service.json"),
        )
    }

    async fn attach(
        &self,
        request: AttachRequest,
        permission: StartPermission,
        cli: Option<PathBuf>,
    ) -> Result<super::LocalAttached, LocalAttachError> {
        attach_local(LocalAttach {
            request,
            permission,
            source: self.source(),
            store: &self.store,
            secrets: &self.secrets,
            cli,
            coordinator: &self.coordinator,
            runner: self.runner.clone(),
            timeout: Duration::from_millis(100),
        })
        .await
    }
}

#[tokio::test]
async fn no_start_server_reports_a_missing_service_without_running_anything() {
    let fixture = fixture();
    for request in [
        AttachRequest::EnsureLocal,
        AttachRequest::DiscoverLocal,
        AttachRequest::RepairLocal,
    ] {
        let error = fixture
            .attach(
                request.clone(),
                StartPermission::Forbidden,
                Some(PathBuf::from("opencode")),
            )
            .await
            .expect_err("nothing is running");
        assert!(
            matches!(error, LocalAttachError::Refused(_)),
            "{request:?}: {error}"
        );
    }
    assert_eq!(fixture.runner.starts.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.runner.restarts.load(Ordering::SeqCst), 0);
    assert!(profiles::stored_servers(&fixture.store)
        .expect("list")
        .is_empty());
}

#[tokio::test]
async fn an_explicit_ensure_starts_once_and_verifies_instead_of_trusting_the_command() {
    let fixture = fixture();
    let error = fixture
        .attach(
            AttachRequest::EnsureLocal,
            StartPermission::Allowed,
            Some(PathBuf::from("opencode")),
        )
        .await
        .expect_err("the fake start writes no registration");
    // The command "succeeded"; no verified registration followed, so this is
    // not a connection.
    assert!(
        matches!(
            error,
            LocalAttachError::Start(EnsureFailure::InvalidRegistration { .. })
        ),
        "{error}"
    );
    assert_eq!(fixture.runner.starts.load(Ordering::SeqCst), 1);
    assert!(profiles::stored_servers(&fixture.store)
        .expect("list")
        .is_empty());
}

#[tokio::test]
async fn a_permitted_start_without_a_cli_is_reported_as_such() {
    let fixture = fixture();
    let error = fixture
        .attach(AttachRequest::EnsureLocal, StartPermission::Allowed, None)
        .await
        .expect_err("no CLI");
    assert!(matches!(error, LocalAttachError::NoCli), "{error}");
}

#[tokio::test]
async fn repair_restarts_and_then_requires_verification() {
    let fixture = fixture();
    let error = fixture
        .attach(
            AttachRequest::RepairLocal,
            StartPermission::Allowed,
            Some(PathBuf::from("opencode")),
        )
        .await
        .expect_err("still nothing registered");
    assert!(
        matches!(
            error,
            LocalAttachError::Refused(AttachRefusal::StillNotRunning)
        ),
        "{error}"
    );
    assert_eq!(fixture.runner.restarts.load(Ordering::SeqCst), 1);
    assert_eq!(
        fixture.runner.starts.load(Ordering::SeqCst),
        0,
        "no second start after restart"
    );
}

#[tokio::test]
async fn remote_requests_are_not_handled_here() {
    let fixture = fixture();
    let error = fixture
        .attach(
            AttachRequest::AttachUrl,
            StartPermission::Allowed,
            Some(PathBuf::from("opencode")),
        )
        .await
        .expect_err("remote");
    assert!(matches!(error, LocalAttachError::NotLocal));
    assert_eq!(fixture.runner.starts.load(Ordering::SeqCst), 0);
}

#[test]
fn wrapping_variants_expose_their_causes() {
    use std::error::Error as _;

    use profiles::ProfileError;

    let profile = LocalAttachError::Profile(ProfileError::NoLocalService);
    let source = profile.source().expect("profile cause");
    assert!(source.to_string().contains("no local OpenCode service"));

    let start = LocalAttachError::Start(EnsureFailure::TimedOut);
    let source = start.source().expect("start cause");
    assert_eq!(source.to_string(), "the start command timed out");

    assert!(LocalAttachError::NoCli.source().is_none());
}
