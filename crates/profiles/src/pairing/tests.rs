use fake_opencode::server::FakeConfig;
use fake_opencode::FakeServer;
use identity::ServerId;
use platform_api::CredentialSlot;
use platform_api::MemorySecretStore;
use platform_api::SecretRef;
use platform_api::SecretStore;
use platform_api::SecretString;
use storage_redb::Store;
use tempfile::TempDir;

use super::commit;
use super::pair;
use super::PairError;
use super::PairOptions;
use super::PairRequest;
use crate::rename_server;
use crate::resolve_stored;
use crate::stored_servers;
use crate::unpair_server;
use crate::ProfileError;

struct Host {
    _directory: TempDir,
    store: Store,
    secrets: MemorySecretStore,
}

fn host() -> Host {
    let directory = TempDir::new().expect("temporary directory");
    let store = Store::open(&directory.path().join("profiles.redb")).expect("open");
    Host {
        _directory: directory,
        store,
        secrets: MemorySecretStore::new(),
    }
}

async fn server(password: Option<&str>, codes: &[&str]) -> FakeServer {
    FakeServer::start(FakeConfig {
        password: password.map(str::to_owned),
        pairing_codes: codes.iter().map(|code| (*code).to_owned()).collect(),
        ..FakeConfig::default()
    })
    .await
    .expect("fake server")
}

fn link(server: &FakeServer, code: &str) -> PairRequest {
    PairRequest::Link(format!("{}/auth/connect/{code}", server.base_url()))
}

#[tokio::test]
async fn a_valid_code_pairs_once_and_a_replayed_or_unknown_code_is_refused() {
    let fake = server(Some("server-password"), &["good-code"]).await;
    let host = host();
    let options = PairOptions::default();

    let outcome = pair(
        &host.store,
        &host.secrets,
        link(&fake, "good-code"),
        &options,
    )
    .await
    .expect("valid code pairs");
    assert_eq!(outcome.version, "2.3.0");
    assert!(!outcome.updated_existing);
    let server = outcome.resolved.server();
    let stored = host.store.profile(server).expect("read").expect("profile");
    let reference: SecretRef = stored
        .auth_ref
        .as_ref()
        .expect("credential reference")
        .parse()
        .expect("valid reference");
    assert_eq!(
        host.secrets
            .get(&reference)
            .expect("read")
            .map(|s| s.expose().to_owned()),
        Some("token-good-code".to_owned()),
        "the redeemed token, not the code, is the stored secret"
    );
    assert_eq!(stored.auth_ref.as_deref(), Some(reference.as_str()));
    assert!(!format!("{stored:?}").contains("token-good-code"));

    // The same code again (replay) and a code the server never issued or has
    // expired are the same answer from OpenCode: 401. Nothing new is stored.
    for code in ["good-code", "expired-code"] {
        let error = pair(&host.store, &host.secrets, link(&fake, code), &options)
            .await
            .expect_err("refused");
        assert!(
            matches!(error, PairError::Unauthorized),
            "{code}: {error:?}"
        );
    }
    assert_eq!(stored_servers(&host.store).expect("list").len(), 1);
    fake.shutdown();
}

#[tokio::test]
async fn manual_pairing_verifies_before_storing_anything() {
    let fake = server(Some("right"), &[]).await;
    let host = host();
    let options = PairOptions::default();
    let wrong = PairRequest::Manual {
        url: fake.base_url(),
        password: Some(SecretString::new("wrong")),
    };
    assert!(matches!(
        pair(&host.store, &host.secrets, wrong, &options).await,
        Err(PairError::Unauthorized)
    ));
    assert!(stored_servers(&host.store).expect("list").is_empty());

    let old = FakeServer::start(FakeConfig {
        version: "1.9.0".into(),
        ..FakeConfig::default()
    })
    .await
    .expect("fake");
    let anonymous = PairRequest::Manual {
        url: old.base_url(),
        password: None,
    };
    assert!(matches!(
        pair(&host.store, &host.secrets, anonymous, &options).await,
        Err(PairError::Incompatible { version }) if version == "1.9.0"
    ));
    assert!(stored_servers(&host.store).expect("list").is_empty());
    fake.shutdown();
    old.shutdown();
}

#[tokio::test]
async fn a_failed_displaced_secret_delete_after_commit_still_pairs() {
    // Regression for OC-13#4 on the async pair() path (the manual
    // path has its own fault-injection test): re-pairing replaces the
    // credential, the displaced-secret delete fails after the commit,
    // and pairing must still succeed with the profile stored.
    struct FailDelete {
        inner: std::sync::Arc<MemorySecretStore>,
    }
    impl SecretStore for FailDelete {
        fn put(
            &self,
            reference: &SecretRef,
            secret: &SecretString,
        ) -> Result<(), platform_api::SecretStoreError> {
            self.inner.put(reference, secret)
        }
        fn get(
            &self,
            reference: &SecretRef,
        ) -> Result<Option<SecretString>, platform_api::SecretStoreError> {
            self.inner.get(reference)
        }
        fn delete(&self, _reference: &SecretRef) -> Result<bool, platform_api::SecretStoreError> {
            Err(platform_api::SecretStoreError::Unavailable {
                reason: "injected delete failure".into(),
            })
        }
    }
    let fake = server(Some("right"), &[]).await;
    let directory = TempDir::new().expect("temporary directory");
    let store = Store::open(&directory.path().join("profiles.redb")).expect("open");
    let secrets = FailDelete {
        inner: std::sync::Arc::new(MemorySecretStore::new()),
    };
    let options = PairOptions::default();
    let first = pair(
        &store,
        &secrets,
        PairRequest::Manual {
            url: fake.base_url(),
            password: Some(SecretString::new("right")),
        },
        &options,
    )
    .await
    .expect("first pair");
    let server = first.resolved.server();
    let second = pair(
        &store,
        &secrets,
        PairRequest::Manual {
            url: fake.base_url(),
            password: Some(SecretString::new("right")),
        },
        &options,
    )
    .await
    .expect("re-pair succeeds despite the post-commit delete failure");
    assert!(second.updated_existing);
    assert_eq!(second.resolved.server(), server);
    let stored = store.profile(server).expect("read").expect("profile");
    assert_eq!(stored.endpoint, fake.base_url());
    fake.shutdown();
}

#[tokio::test]
async fn addresses_are_checked_before_any_request() {
    let host = host();
    let options = PairOptions::default();
    for (url, expect_insecure) in [
        ("http://example.test:4096", true),
        ("https://user:pass@example.test", false),
        ("https://example.test/?token=1", false),
    ] {
        let error = pair(
            &host.store,
            &host.secrets,
            PairRequest::Manual {
                url: url.to_owned(),
                password: Some(SecretString::new("p")),
            },
            &options,
        )
        .await
        .expect_err("refused");
        assert_eq!(
            matches!(error, PairError::InsecureTransport { .. }),
            expect_insecure,
            "{url}: {error:?}"
        );
        assert!(
            matches!(
                error,
                PairError::InsecureTransport { .. } | PairError::Endpoint(_)
            ),
            "{url}: {error:?}"
        );
    }
    let leaky = PairRequest::Link("https://u:p@example.test/auth/connect/c".to_owned());
    assert!(matches!(
        pair(&host.store, &host.secrets, leaky, &options).await,
        Err(PairError::Link(_))
    ));
}

#[tokio::test]
async fn re_pairing_an_endpoint_keeps_its_identity_and_names_stay_distinct() {
    let fake = server(Some("pw"), &["one", "two"]).await;
    let other = server(None, &[]).await;
    let host = host();
    let named = PairOptions {
        alias: Some("box".to_owned()),
        ..PairOptions::default()
    };
    let first = pair(&host.store, &host.secrets, link(&fake, "one"), &named)
        .await
        .expect("first");
    // A trailing slash is the same endpoint.
    let again = pair(
        &host.store,
        &host.secrets,
        PairRequest::Link(format!("{}/auth/connect/two", fake.base_url())),
        &PairOptions::default(),
    )
    .await
    .expect("re-pair");
    assert!(again.updated_existing);
    assert_eq!(again.resolved.server(), first.resolved.server());
    let profile = host
        .store
        .profile(first.resolved.server())
        .expect("read")
        .expect("kept");
    assert_eq!(
        profile.alias.as_deref(),
        Some("box"),
        "re-pairing keeps the name"
    );

    let second = pair(
        &host.store,
        &host.secrets,
        PairRequest::Manual {
            url: format!("{}/", other.base_url()),
            password: None,
        },
        &named,
    )
    .await
    .expect("second server");
    assert_ne!(second.resolved.server(), first.resolved.server());
    let alias = host
        .store
        .profile(second.resolved.server())
        .expect("read")
        .expect("p")
        .alias;
    assert_eq!(alias.as_deref(), Some("box (2)"));
    fake.shutdown();
    other.shutdown();
}

/// Pair two hosts, rename one, unpair it, and reconnect the survivor: the
/// headless lifecycle a second client (Margarita, a CLI) runs.
#[tokio::test]
async fn two_hosts_pair_rename_unpair_and_reconnect() {
    let alpha = server(Some("a"), &["code-a"]).await;
    let beta = server(Some("b"), &[]).await;
    let host = host();
    let options = PairOptions::default();
    let a = pair(&host.store, &host.secrets, link(&alpha, "code-a"), &options)
        .await
        .expect("alpha")
        .resolved
        .server();
    let b = pair(
        &host.store,
        &host.secrets,
        PairRequest::Manual {
            url: beta.base_url(),
            password: Some(SecretString::new("b")),
        },
        &options,
    )
    .await
    .expect("beta")
    .resolved
    .server();
    assert_eq!(stored_servers(&host.store).expect("list").len(), 2);

    assert!(rename_server(&host.store, a, "Alpha box").expect("rename"));
    let reconnected = pair(
        &host.store,
        &host.secrets,
        PairRequest::Existing(a),
        &options,
    )
    .await
    .expect("reconnect alpha");
    assert_eq!(reconnected.resolved.server(), a);

    let detached: SecretRef = host
        .store
        .profile(a)
        .expect("read")
        .expect("profile")
        .auth_ref
        .expect("reference")
        .parse()
        .expect("valid reference");
    assert!(unpair_server(&host.store, &host.secrets, a).expect("unpair"));
    assert!(host.secrets.get(&detached).expect("read").is_none());
    assert!(matches!(
        pair(&host.store, &host.secrets, PairRequest::Existing(a), &options).await,
        Err(PairError::NotPaired(server)) if server == a
    ));
    let survivor = pair(
        &host.store,
        &host.secrets,
        PairRequest::Existing(b),
        &options,
    )
    .await
    .expect("beta reconnects");
    assert!(survivor.resolved.credential().is_some());
    assert!(resolve_stored(&host.store, &host.secrets, b)
        .expect("resolve")
        .is_some());
    alpha.shutdown();
    beta.shutdown();
}

#[test]
fn a_failed_profile_write_restores_the_previous_credential() {
    let secrets = MemorySecretStore::new();
    let reference = SecretRef::for_server(ServerId::new(), CredentialSlot::AuthToken);
    let failing = || {
        Err(ProfileError::Unavailable {
            reason: "disk full".to_owned(),
        })
    };

    // A new pairing: the secret written for it is removed again.
    assert!(commit(
        &secrets,
        &reference,
        Some(&SecretString::new("new")),
        failing
    )
    .is_err());
    assert!(secrets.get(&reference).expect("read").is_none());

    // A re-pair: the working credential survives the failed update.
    secrets
        .put(&reference, &SecretString::new("working"))
        .expect("seed");
    assert!(commit(
        &secrets,
        &reference,
        Some(&SecretString::new("new")),
        failing
    )
    .is_err());
    assert!(commit(&secrets, &reference, None, failing).is_err());
    assert_eq!(
        secrets
            .get(&reference)
            .expect("read")
            .map(|s| s.expose().to_owned()),
        Some("working".to_owned())
    );

    // Success replaces it.
    commit(
        &secrets,
        &reference,
        Some(&SecretString::new("new")),
        || Ok(()),
    )
    .expect("commit");
    assert_eq!(
        secrets
            .get(&reference)
            .expect("read")
            .map(|s| s.expose().to_owned()),
        Some("new".to_owned())
    );
}
