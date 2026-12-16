use std::fs;
use std::path::Path;

use identity::ServerId;
use platform_api::MemorySecretStore;
use platform_api::SecretRef;
use platform_api::SecretStore;
use platform_api::ServiceChannel;
use platform_api::ServiceRegistrationFile;
use profiles::ensure_local_server_id;
use profiles::resolve_local;
use profiles::BindingPolicy;
use profiles::ProfileError;
use storage_redb::ServerProfile;
use storage_redb::Store;
use tempfile::TempDir;
use transport::Credential;

mod support;

const FIRST: &str = r#"{"id":"svc_1","version":"2.3.0","url":"http://127.0.0.1:4096","pid":4242,"password":"first"}"#;

struct Fixture {
    directory: TempDir,
    store: Store,
    secrets: MemorySecretStore,
}

impl Fixture {
    fn new() -> Self {
        let directory = support::private_temp_root();
        let store = Store::open(&directory.path().join("profiles.redb"))
            .expect("profile database should open");
        Self {
            directory,
            store,
            secrets: MemorySecretStore::new(),
        }
    }

    fn write_record(&self, body: &str) {
        write_record(self.directory.path(), body);
    }

    fn registration(&self) -> ServiceRegistrationFile {
        ServiceRegistrationFile::new(self.directory.path(), ServiceChannel::Local)
    }

    fn resolve(
        &self,
        server: ServerId,
        policy: BindingPolicy,
    ) -> Result<Option<profiles::ResolvedServer>, ProfileError> {
        resolve_local(
            &self.store,
            &self.secrets,
            &self.registration(),
            server,
            policy,
        )
    }
}

fn write_record(root: &Path, body: &str) {
    let directory = root.join("opencode");
    fs::create_dir_all(&directory).expect("state directory should be created");
    let path = directory.join(ServiceChannel::Local.file_name());
    fs::write(&path, body).expect("record should be written");
    make_private(&path);
}

fn make_private(path: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))
            .expect("record permissions should be private");
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
}

fn password(resolved: &profiles::ResolvedServer) -> String {
    match resolved.credential().expect("credential should be present") {
        Credential::Basic { password, .. } => password.expose().to_owned(),
        Credential::Bearer { .. } => panic!("the local service uses Basic auth"),
    }
}

fn auth_reference(fixture: &Fixture, server: ServerId) -> SecretRef {
    fixture
        .store
        .profile(server)
        .expect("read profile")
        .expect("profile")
        .auth_ref
        .expect("reference")
        .parse()
        .expect("valid reference")
}

#[test]
fn concurrent_first_use_adopts_one_local_identity() {
    // Regression for audit #162, same shape as the manual identity.
    let fixture = Fixture::new();
    let winners: Vec<ServerId> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..8)
            .map(|_| scope.spawn(|| ensure_local_server_id(&fixture.store).expect("identity")))
            .collect();
        handles
            .into_iter()
            .map(|handle| handle.join().expect("thread joins"))
            .collect()
    });
    assert!(winners.windows(2).all(|pair| pair[0] == pair[1]));
    assert_eq!(
        ensure_local_server_id(&fixture.store).expect("reuse"),
        winners[0]
    );
}

#[test]
fn first_use_binds_persists_and_reconnects() {
    let fixture = Fixture::new();
    fixture.write_record(FIRST);
    let server = ensure_local_server_id(&fixture.store).expect("server id should be created");

    assert_eq!(
        ensure_local_server_id(&fixture.store).expect("server id should be reused"),
        server
    );

    let resolved = fixture
        .resolve(server, BindingPolicy::BindIfMissing)
        .expect("first use should resolve")
        .expect("record should exist");
    assert_eq!(resolved.server(), server);
    assert_eq!(password(&resolved), "first");
    assert!(resolved.capabilities().is_trusted_local());
    assert_eq!(
        resolved
            .service()
            .expect("a local profile has a verified service")
            .service_id(),
        Some("svc_1")
    );

    let profile = fixture
        .store
        .profile(server)
        .expect("profile should read")
        .expect("profile should exist");
    assert!(profile.local);
    assert_eq!(
        profile
            .local_source
            .as_ref()
            .expect("the validated source persists")
            .channel,
        "local"
    );
    assert!(profile
        .local_source
        .as_ref()
        .expect("the validated source persists")
        .path
        .ends_with("service-local.json"));
    assert_eq!(
        profile.auth_ref.as_deref(),
        Some(auth_reference(&fixture, server).as_str())
    );
    assert_eq!(profile.endpoint, "http://127.0.0.1:4096/");

    let reconnected = fixture
        .resolve(server, BindingPolicy::ExistingOnly)
        .expect("reconnect should resolve")
        .expect("record should exist");
    assert_eq!(reconnected.server(), server);
    assert_eq!(password(&reconnected), "first");
    assert_eq!(
        reconnected
            .service()
            .expect("a local profile has a verified service")
            .service_id(),
        Some("svc_1")
    );
}

#[test]
fn a_restarted_daemon_keeps_the_profile_and_binding() {
    let fixture = Fixture::new();
    fixture.write_record(FIRST);
    let server = ensure_local_server_id(&fixture.store).expect("server id should be created");
    fixture
        .resolve(server, BindingPolicy::BindIfMissing)
        .expect("first use should resolve");

    // Generation B: new UUID, PID and port from the same validated source.
    fixture.write_record(
        r#"{"id":"svc_2","version":"2.4.0","url":"http://127.0.0.1:4097","pid":4243,"password":"second"}"#,
    );
    let resolved = fixture
        .resolve(server, BindingPolicy::ExistingOnly)
        .expect("a normal restart must not change trust")
        .expect("record should exist");

    assert_eq!(resolved.server(), server);
    assert!(resolved.capabilities().is_trusted_local());
    assert_eq!(
        resolved.service().expect("verified service").service_id(),
        Some("svc_2")
    );
    assert_eq!(resolved.endpoint().base().port(), Some(4097));

    let profile = fixture
        .store
        .profile(server)
        .expect("profile should read")
        .expect("profile should exist");
    assert_eq!(
        profile
            .local_source
            .as_ref()
            .expect("source survives restart")
            .path,
        fixture.registration().path().display().to_string()
    );
    assert_eq!(profile.local_installation.as_deref(), Some("svc_2"));
}

#[test]
fn a_changed_registration_source_fails_closed() {
    let fixture = Fixture::new();
    fixture.write_record(FIRST);
    let server = ensure_local_server_id(&fixture.store).expect("server id should be created");
    fixture
        .resolve(server, BindingPolicy::BindIfMissing)
        .expect("first use should resolve");

    // Rewrite the stored source to the other channel. The same bytes on a
    // different validated path are a different registration authority.
    let profile = fixture
        .store
        .profile(server)
        .expect("profile should read")
        .expect("profile should exist");
    let mut moved = profile.clone();
    moved.local_source = Some(storage_redb::LocalSourceRecord::new(
        "default",
        fixture
            .directory
            .path()
            .join("opencode")
            .join("service.json")
            .display()
            .to_string(),
    ));
    fixture
        .store
        .compare_and_put_profile(
            server,
            &fixture.store.profile_snapshot(server).expect("snapshot"),
            &moved,
        )
        .expect("moved profile should write");

    let error = fixture
        .resolve(server, BindingPolicy::ExistingOnly)
        .expect_err("a changed registration authority must fail closed");
    assert!(matches!(error, ProfileError::TrustChanged { .. }));
}

#[test]
fn an_unbound_record_grants_no_local_capability() {
    let fixture = Fixture::new();
    fixture.write_record(FIRST);
    let server = ensure_local_server_id(&fixture.store).expect("server id should be created");

    let error = fixture
        .resolve(server, BindingPolicy::ExistingOnly)
        .expect_err("no profile means no binding");
    assert!(matches!(error, ProfileError::NotBound { .. }));

    let discovered = fixture
        .registration()
        .discover()
        .expect("record should be valid")
        .expect("record should exist");
    let capabilities = platform_api::grant(server, Some(discovered.service()), None);
    assert!(!capabilities.is_trusted_local());
    assert!(capabilities
        .require(platform_api::Capability::DiscoverLocalService)
        .is_err());
}

#[test]
fn an_existing_manual_profile_is_not_rebound_implicitly() {
    let fixture = Fixture::new();
    fixture.write_record(FIRST);
    let server = ensure_local_server_id(&fixture.store).expect("server id should be created");
    fixture
        .store
        .put_profile(
            server,
            &ServerProfile {
                codex: None,
                amaretto: None,
                harness: storage_redb::HarnessKind::OpenCode,
                alias: Some("Manual".into()),
                endpoint: "https://example.test:8443".into(),
                local: false,
                local_installation: None,
                local_source: None,
                auth_ref: None,
                allow_plaintext: false,
                paired_at_ms: 7,
            },
        )
        .expect("manual profile should be written");

    let error = fixture
        .resolve(server, BindingPolicy::BindIfMissing)
        .expect_err("an existing manual profile needs an explicit migration");

    assert!(matches!(error, ProfileError::NotBound { .. }));
}

#[test]
fn a_rotated_record_password_updates_the_store() {
    let fixture = Fixture::new();
    fixture.write_record(FIRST);
    let server = ensure_local_server_id(&fixture.store).expect("server id should be created");
    fixture
        .resolve(server, BindingPolicy::BindIfMissing)
        .expect("first use should resolve");

    fixture.write_record(
        r#"{"id":"svc_1","version":"2.3.0","url":"http://127.0.0.1:4096","pid":4242,"password":"rotated"}"#,
    );
    let resolved = fixture
        .resolve(server, BindingPolicy::ExistingOnly)
        .expect("reconnect should resolve")
        .expect("record should exist");

    assert_eq!(password(&resolved), "rotated");
    assert_eq!(
        fixture
            .secrets
            .get(&auth_reference(&fixture, server))
            .expect("lookup should succeed")
            .expect("credential should exist")
            .expose(),
        "rotated"
    );
}

#[test]
fn removing_the_password_clears_the_stored_credential_and_reference() {
    let fixture = Fixture::new();
    fixture.write_record(FIRST);
    let server = ensure_local_server_id(&fixture.store).expect("server id should be created");
    fixture
        .resolve(server, BindingPolicy::BindIfMissing)
        .expect("first use should resolve");

    let previous_reference = auth_reference(&fixture, server);
    fixture.write_record(
        r#"{"id":"svc_1","version":"2.3.0","url":"http://127.0.0.1:4096","pid":4242}"#,
    );
    let resolved = fixture
        .resolve(server, BindingPolicy::ExistingOnly)
        .expect("reconnect should resolve")
        .expect("record should exist");

    assert!(resolved.credential().is_none());
    assert!(fixture
        .secrets
        .get(&previous_reference)
        .expect("lookup should succeed")
        .is_none());
    let profile = fixture
        .store
        .profile(server)
        .expect("profile should read")
        .expect("profile should exist");
    assert!(profile.auth_ref.is_none());
}

#[test]
fn a_port_change_keeps_the_binding_and_updates_the_endpoint() {
    let fixture = Fixture::new();
    fixture.write_record(FIRST);
    let server = ensure_local_server_id(&fixture.store).expect("server id should be created");
    fixture
        .resolve(server, BindingPolicy::BindIfMissing)
        .expect("first use should resolve");

    fixture.write_record(
        r#"{"id":"svc_1","version":"2.3.0","url":"http://127.0.0.1:4098","pid":4244,"password":"first"}"#,
    );
    let resolved = fixture
        .resolve(server, BindingPolicy::ExistingOnly)
        .expect("reconnect should resolve")
        .expect("record should exist");

    assert_eq!(resolved.endpoint().base().port(), Some(4098));
    let profile = fixture
        .store
        .profile(server)
        .expect("profile should read")
        .expect("profile should exist");
    assert_eq!(profile.local_installation.as_deref(), Some("svc_1"));
    assert!(profile.local_source.is_some());
    assert_eq!(profile.endpoint, "http://127.0.0.1:4098/");
}

#[test]
fn a_missing_record_is_not_an_error_and_produces_no_profile() {
    let fixture = Fixture::new();
    let server = ensure_local_server_id(&fixture.store).expect("server id should be created");

    let resolved = fixture
        .resolve(server, BindingPolicy::BindIfMissing)
        .expect("absence is not a failure");
    assert!(resolved.is_none());
    assert!(fixture
        .store
        .profile(server)
        .expect("profile should read")
        .is_none());
}

#[test]
fn an_invalid_stored_server_id_is_reported() {
    let fixture = Fixture::new();
    fixture
        .store
        .put_preference(profiles::LOCAL_SERVER_PREFERENCE, "not-a-server-id")
        .expect("preference should be written");

    let error = ensure_local_server_id(&fixture.store).expect_err("invalid id must fail");

    assert!(matches!(error, ProfileError::InvalidServerId { .. }));
}

fn write_channel(root: &Path, channel: ServiceChannel, body: &str) {
    let directory = root.join("opencode");
    fs::create_dir_all(&directory).expect("state directory should be created");
    let path = directory.join(channel.file_name());
    fs::write(&path, body).expect("record should be written");
    make_private(&path);
}

const LEGACY_PROFILE_ID: &str = "svc_generation_a";

#[test]
fn a_version_one_profile_migrates_when_one_source_is_healthy() {
    let fixture = Fixture::new();
    fixture.write_record(FIRST);
    let server = ServerId::new();
    fixture
        .store
        .put_profile(
            server,
            &ServerProfile {
                codex: None,
                amaretto: None,
                harness: storage_redb::HarnessKind::OpenCode,
                alias: Some("Local OpenCode".into()),
                endpoint: "http://127.0.0.1:4096/".into(),
                local: true,
                local_installation: Some(LEGACY_PROFILE_ID.into()),
                local_source: None,
                auth_ref: None,
                allow_plaintext: true,
                paired_at_ms: 11,
            },
        )
        .expect("legacy profile");

    let resolved = profiles::resolve_stored_local_at(
        &fixture.store,
        &fixture.secrets,
        server,
        Some(fixture.directory.path()),
    )
    .expect("migration should succeed")
    .expect("the service exists");
    assert_eq!(resolved.server(), server);
    assert!(resolved.capabilities().is_trusted_local());

    let migrated = fixture
        .store
        .profile(server)
        .expect("profile")
        .expect("profile exists");
    assert!(migrated.local_source.is_some());
    assert_eq!(migrated.paired_at_ms, 11, "pairing time is preserved");
}

#[test]
fn two_healthy_sources_surface_a_source_choice_instead_of_guessing() {
    let fixture = Fixture::new();
    write_channel(fixture.directory.path(), ServiceChannel::Default, FIRST);
    write_channel(
        fixture.directory.path(),
        ServiceChannel::Local,
        r#"{"id":"svc_dev","version":"2.3.0","url":"http://127.0.0.1:4097","pid":4243,"password":"dev"}"#,
    );
    let server = ServerId::new();
    fixture
        .store
        .put_profile(
            server,
            &ServerProfile {
                codex: None,
                amaretto: None,
                harness: storage_redb::HarnessKind::OpenCode,
                alias: Some("Local OpenCode".into()),
                endpoint: "http://127.0.0.1:4096/".into(),
                local: true,
                local_installation: Some(LEGACY_PROFILE_ID.into()),
                local_source: None,
                auth_ref: None,
                allow_plaintext: true,
                paired_at_ms: 11,
            },
        )
        .expect("legacy profile");

    let error = profiles::resolve_stored_local_at(
        &fixture.store,
        &fixture.secrets,
        server,
        Some(fixture.directory.path()),
    )
    .expect_err("two plausible sources must not be guessed");
    match error {
        ProfileError::AmbiguousLegacyLocalSource { options, .. } => {
            assert_eq!(options.len(), 2);
            assert!(options[0].default_channel);
            assert!(!options[1].default_channel);
        }
        other => panic!("expected AmbiguousLegacyLocalSource, got {other:?}"),
    }
}

#[test]
fn migration_preserves_cached_sessions_and_drafts() {
    let fixture = Fixture::new();
    fixture.write_record(FIRST);
    let server = ServerId::new();
    let session = identity::SessionId::try_new("ses_cached").expect("session id");
    fixture
        .store
        .put_profile(
            server,
            &ServerProfile {
                codex: None,
                amaretto: None,
                harness: storage_redb::HarnessKind::OpenCode,
                alias: Some("Local OpenCode".into()),
                endpoint: "http://127.0.0.1:4096/".into(),
                local: true,
                local_installation: Some(LEGACY_PROFILE_ID.into()),
                local_source: None,
                auth_ref: None,
                allow_plaintext: true,
                paired_at_ms: 11,
            },
        )
        .expect("legacy profile");
    fixture
        .store
        .upsert_session(
            server,
            &storage_redb::SessionRecord {
                session_id: session.as_str().to_owned(),
                project_id: "prj_cached".into(),
                location: "/srv/repo".into(),
                title: "Cached session".into(),
                parent_session_id: None,
                updated_ms: 5,
                archived: false,
                revision: 1,
            },
        )
        .expect("session");
    fixture
        .store
        .put_draft(
            server,
            session.as_str(),
            &storage_redb::DraftRecord {
                text: "keep this draft".into(),
                updated_ms: 6,
                ..storage_redb::DraftRecord::default()
            },
        )
        .expect("draft");

    profiles::resolve_stored_local_at(
        &fixture.store,
        &fixture.secrets,
        server,
        Some(fixture.directory.path()),
    )
    .expect("migration should succeed");

    assert!(
        fixture
            .store
            .session(server, &session)
            .expect("session")
            .is_some(),
        "migration must not discard cached conversations"
    );
    assert_eq!(
        fixture
            .store
            .draft(server, session.as_str())
            .expect("draft")
            .expect("draft exists")
            .text,
        "keep this draft"
    );
}

#[test]
fn migrated_profile_is_rebuilt_under_the_given_state_root() {
    // Regression for audit #180: the explicit root must not be ignored
    // for a migrated (local_source) profile. The channel is preserved;
    // the absolute path is rebuilt under the given root.
    let fixture = Fixture::new();
    fixture.write_record(FIRST);
    let server = ServerId::new();
    fixture
        .store
        .put_profile(
            server,
            &ServerProfile {
                codex: None,
                amaretto: None,
                harness: storage_redb::HarnessKind::OpenCode,
                alias: Some("Local OpenCode".into()),
                endpoint: "http://127.0.0.1:4096/".into(),
                local: true,
                local_installation: Some("svc_1".into()),
                local_source: Some(storage_redb::LocalSourceRecord::new(
                    "local".to_owned(),
                    "/nonexistent-old-home/opencode/service-local.json".to_owned(),
                )),
                auth_ref: None,
                allow_plaintext: true,
                paired_at_ms: 11,
            },
        )
        .expect("migrated profile");

    let resolved = profiles::resolve_stored_local_at(
        &fixture.store,
        &fixture.secrets,
        server,
        Some(fixture.directory.path()),
    )
    .expect("resolve under the given root")
    .expect("the service exists under the given root");
    assert_eq!(resolved.server(), server);
    let stored = fixture
        .store
        .profile(server)
        .expect("read")
        .expect("profile");
    let source = stored.local_source.expect("source persists");
    assert_eq!(source.channel, "local");
    assert_eq!(
        source.path,
        fixture.registration().path().display().to_string()
    );
}

#[test]
fn a_relative_stored_source_path_is_not_a_trust_anchor() {
    // Regression for OC-13#5: a relative stored registration path
    // would resolve under the process working directory.
    let relative =
        storage_redb::LocalSourceRecord::new("default", "checkout/opencode/service.json");
    assert!(profiles::source_from_record(&relative).is_none());
    let empty = storage_redb::LocalSourceRecord::new("default", "");
    assert!(profiles::source_from_record(&empty).is_none());
    let absolute = storage_redb::LocalSourceRecord::new(
        "default",
        "/home/tester/.local/state/opencode/service.json",
    );
    let source = profiles::source_from_record(&absolute).expect("absolute path converts");
    assert_eq!(
        source.path(),
        Path::new("/home/tester/.local/state/opencode/service.json")
    );
}

#[test]
fn repair_refuses_a_manual_remote_profile() {
    // Regression for OC-13#6: repair must not retarget a manual
    // remote profile at the discovered loopback daemon.
    let fixture = Fixture::new();
    fixture.write_record(FIRST);
    let server = ensure_local_server_id(&fixture.store).expect("server id should be created");
    fixture
        .store
        .put_profile(
            server,
            &ServerProfile {
                codex: None,
                amaretto: None,
                harness: storage_redb::HarnessKind::OpenCode,
                alias: Some("Manual".into()),
                endpoint: "https://example.test:8443".into(),
                local: false,
                local_installation: None,
                local_source: None,
                auth_ref: None,
                allow_plaintext: false,
                paired_at_ms: 7,
            },
        )
        .expect("manual profile should be written");

    let error = profiles::repair_local(&fixture.store, &fixture.secrets, server)
        .expect_err("a manual remote profile needs an explicit migration, not repair");
    assert!(matches!(error, ProfileError::NotBound { .. }));
    let stored = fixture
        .store
        .profile(server)
        .expect("read profile")
        .expect("profile still present");
    assert!(!stored.local);
    assert_eq!(stored.endpoint, "https://example.test:8443");
}

#[test]
fn repair_rebinds_a_missing_credential_under_the_same_server_id() {
    let fixture = Fixture::new();
    fixture.write_record(FIRST);
    let server = ensure_local_server_id(&fixture.store).expect("server id");
    fixture
        .resolve(server, BindingPolicy::BindIfMissing)
        .expect("bind");
    fixture
        .secrets
        .delete(&auth_reference(&fixture, server))
        .expect("delete credential");

    let error = profiles::resolve_stored_local_at(
        &fixture.store,
        &fixture.secrets,
        server,
        Some(fixture.directory.path()),
    )
    .expect_err("missing credential needs an explicit repair");
    assert!(matches!(
        error,
        ProfileError::Local(platform_api::LocalProfileError::MissingCredential { .. })
    ));

    let repaired = profiles::repair_local(&fixture.store, &fixture.secrets, server)
        .expect("repair")
        .expect("service exists");
    assert_eq!(repaired.server(), server);
    assert!(repaired.capabilities().is_trusted_local());
}

#[test]
fn reopening_after_a_daemon_restart_keeps_identity_and_cached_state() {
    let directory = support::private_temp_root();
    let path = directory.path().join("profiles.redb");
    let secrets = MemorySecretStore::new();
    write_record(directory.path(), FIRST);
    let server = {
        let store = Store::open(&path).expect("store");
        let server = ensure_local_server_id(&store).expect("server id");
        let registration = ServiceRegistrationFile::new(directory.path(), ServiceChannel::Local);
        resolve_local(
            &store,
            &secrets,
            &registration,
            server,
            BindingPolicy::BindIfMissing,
        )
        .expect("bind")
        .expect("service");
        let session = identity::SessionId::try_new("ses_after_restart").expect("session id");
        store
            .put_draft(
                server,
                session.as_str(),
                &storage_redb::DraftRecord {
                    text: "months of local work".into(),
                    updated_ms: 9,
                    ..storage_redb::DraftRecord::default()
                },
            )
            .expect("draft");
        server
    };

    // Generation B: a new registration UUID, PID and port in the same source.
    write_record(
        directory.path(),
        r#"{"id":"generation-b","version":"2.5.0","url":"http://127.0.0.1:4100","pid":9999,"password":"rotated"}"#,
    );

    let store = Store::open(&path).expect("reopen");
    let resolved = profiles::resolve_stored_local(&store, &secrets, server)
        .expect("a normal restart must not be a trust change")
        .expect("service exists");
    assert_eq!(resolved.server(), server, "same Sandcat ServerId");
    assert!(resolved.capabilities().is_trusted_local());
    assert_eq!(
        store
            .draft(
                server,
                identity::SessionId::try_new("ses_after_restart")
                    .expect("session id")
                    .as_str()
            )
            .expect("draft")
            .expect("draft survives")
            .text,
        "months of local work"
    );
    assert_eq!(
        store
            .preference(profiles::LOCAL_SERVER_PREFERENCE)
            .expect("preference"),
        Some(server.to_string()),
        "the profile identity is stable"
    );
}
