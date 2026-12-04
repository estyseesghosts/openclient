#![cfg(windows)]

use std::fs;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use platform_api::PlatformSecretStore;
use platform_api::SecretRef;
use platform_api::SecretStore;
use platform_api::ServiceChannel;
use platform_api::ServiceRegistrationFile;
use profiles::ensure_local_server_id;
use profiles::resolve_local;
use profiles::BindingPolicy;
use storage_redb::Store;
use transport::Credential;

mod support;

struct Cleanup<'a> {
    secrets: &'a PlatformSecretStore,
    store: &'a Store,
    server: identity::ServerId,
}

impl Drop for Cleanup<'_> {
    fn drop(&mut self) {
        if let Ok(Some(profile)) = self.store.profile(self.server) {
            if let Some(reference) = profile
                .auth_ref
                .and_then(|value| value.parse::<SecretRef>().ok())
            {
                let _ = self.secrets.delete(&reference);
            }
        }
    }
}

fn install_id(prefix: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_nanos());
    format!("{prefix}-{}-{nanos}", std::process::id())
}

fn write_record(root: &std::path::Path, id: &str, port: u16, password: &str) {
    let directory = root.join("opencode");
    fs::create_dir_all(&directory).expect("state directory should be created");
    let body = format!(
        r#"{{"id":"{id}","version":"2.3.0","url":"http://127.0.0.1:{port}","pid":4242,"password":"{password}"}}"#
    );
    fs::write(directory.join(ServiceChannel::Local.file_name()), body)
        .expect("record should be written");
}

#[test]
fn the_desktop_local_flow_uses_the_windows_credential_store() {
    let directory = support::private_temp_root();
    let store =
        Store::open(&directory.path().join("profiles.redb")).expect("profile database should open");
    let secrets = PlatformSecretStore::open().expect("credential store should open");
    let server = ensure_local_server_id(&store).expect("server id should be created");
    let _cleanup = Cleanup {
        secrets: &secrets,
        store: &store,
        server,
    };
    let first_id = install_id("first");
    write_record(directory.path(), &first_id, 4096, "windows-secret");

    let registration = ServiceRegistrationFile::new(directory.path(), ServiceChannel::Local);
    let resolved = resolve_local(
        &store,
        &secrets,
        &registration,
        server,
        BindingPolicy::BindIfMissing,
    )
    .expect("first use should resolve")
    .expect("record should exist");
    assert!(resolved.capabilities().is_trusted_local());
    match resolved.credential().expect("credential should load") {
        Credential::Basic { password, .. } => {
            assert_eq!(password.expose(), "windows-secret");
        }
        Credential::Bearer { .. } => panic!("the local service uses Basic auth"),
    }
    let profile = store
        .profile(server)
        .expect("profile should read")
        .expect("profile should exist");
    assert_eq!(
        profile.local_installation.as_deref(),
        Some(first_id.as_str())
    );
    let reference: SecretRef = profile
        .auth_ref
        .as_deref()
        .expect("credential reference")
        .parse()
        .expect("valid reference");
    assert_eq!(
        secrets
            .get(&reference)
            .expect("keyring lookup")
            .expect("stored credential")
            .expose(),
        "windows-secret"
    );

    let second_id = install_id("second");
    write_record(directory.path(), &second_id, 4097, "other-secret");
    let restarted = resolve_local(
        &store,
        &secrets,
        &registration,
        server,
        BindingPolicy::ExistingOnly,
    )
    .expect("a normal restart must not change trust")
    .expect("the service exists");
    assert_eq!(restarted.server(), server);
    assert!(restarted.capabilities().is_trusted_local());
    assert_eq!(restarted.endpoint().base().port(), Some(4097));
    match restarted.credential().expect("rotated credential") {
        Credential::Basic { password, .. } => {
            assert_eq!(password.expose(), "other-secret");
        }
        Credential::Bearer { .. } => panic!("the local service uses Basic auth"),
    }
    let rotated: SecretRef = store
        .profile(server)
        .expect("read")
        .expect("profile")
        .auth_ref
        .expect("reference")
        .parse()
        .expect("valid reference");
    assert_ne!(rotated, reference);
    assert!(secrets
        .get(&reference)
        .expect("old keyring lookup")
        .is_none());
    assert_eq!(
        secrets
            .get(&rotated)
            .expect("keyring lookup")
            .expect("rotated credential")
            .expose(),
        "other-secret"
    );
}
