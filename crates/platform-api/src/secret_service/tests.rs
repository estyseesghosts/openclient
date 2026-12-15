use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::PoisonError;

use tempfile::TempDir;

use super::SecretServiceStore;
use crate::secret::CredentialSlot;
use crate::secret::SecretRef;
use crate::secret::SecretStore;
use crate::secret::SecretStoreError;
use crate::secret::SecretString;

/// Serialises every test that writes and runs a fixture script.
///
/// Writing an executable file while another test thread forks can hand the
/// fork a copy of the still-open write descriptor, so the exec that follows
/// fails with ETXTBSY (os error 26). Holding this lock from script creation
/// through the store calls that run it keeps those forks apart.
static SCRIPT_LOCK: Mutex<()> = Mutex::new(());

fn exclusive_scripts() -> MutexGuard<'static, ()> {
    SCRIPT_LOCK.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Writes an executable script standing in for `secret-tool`.
fn script(directory: &Path, body: &str) -> PathBuf {
    let path = directory.join("secret-tool");
    fs::write(&path, format!("#!/bin/sh\n{body}\n")).expect("write script");
    fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).expect("chmod");
    path
}

/// A file-backed `secret-tool` that keeps the attribute contract: items are
/// keyed by `service` and `reference`, `lookup` exits 1 silently on a miss,
/// `clear` always succeeds. Every argument list is logged.
fn recording_tool(directory: &Path) -> PathBuf {
    let items = directory.join("items");
    fs::create_dir(&items).expect("items");
    let log = directory.join("argv.log");
    script(
        directory,
        &format!(
            r#"echo "$@" >> "{log}"
command="$1"; shift
[ "$command" = store ] && shift 2
[ "$1" = service ] && [ "$2" = sandcat ] && [ "$3" = reference ] || {{ echo "bad attributes" >&2; exit 2; }}
item="{items}/$4"
case "$command" in
  store) cat > "$item" ;;
  lookup) [ -f "$item" ] || exit 1; cat "$item" ;;
  clear) rm -f "$item" ;;
  *) echo "unknown $command" >&2; exit 2 ;;
esac"#,
            log = log.display(),
            items = items.display(),
        ),
    )
}

#[test]
fn secrets_round_trip_through_stdin_and_never_reach_argv() {
    let _scripts = exclusive_scripts();
    let directory = TempDir::new().expect("temporary directory");
    let store = SecretServiceStore::open_with_program(recording_tool(directory.path()))
        .expect("the recording tool opens");
    let first = SecretRef::for_server(identity::ServerId::new(), CredentialSlot::AuthToken);
    let second = SecretRef::for_server(identity::ServerId::new(), CredentialSlot::AuthToken);

    assert!(store.get(&first).expect("read").is_none());
    store
        .put(&first, &SecretString::new("hunter2 with spaces"))
        .expect("write");
    assert_eq!(
        store
            .get(&first)
            .expect("read")
            .map(|s| s.expose().to_owned()),
        Some("hunter2 with spaces".to_owned())
    );
    assert!(
        store.get(&second).expect("read").is_none(),
        "references are isolated"
    );
    assert!(store.delete(&first).expect("delete"));
    assert!(!store.delete(&first).expect("delete again"));
    assert!(store.get(&first).expect("read").is_none());

    let argv = fs::read_to_string(directory.path().join("argv.log")).expect("log");
    assert!(
        !argv.contains("hunter2"),
        "the secret was passed as an argument"
    );
    assert!(argv.contains(first.as_str()));
}

#[test]
fn a_missing_secret_tool_fails_closed() {
    let _scripts = exclusive_scripts();
    let error = SecretServiceStore::open_with_program("/nonexistent/secret-tool")
        .expect_err("no tool, no store");
    assert!(
        matches!(error, SecretStoreError::Unavailable { .. }),
        "{error:?}"
    );
}

#[test]
fn an_unreachable_service_fails_closed_at_open() {
    let _scripts = exclusive_scripts();
    let directory = TempDir::new().expect("temporary directory");
    // What secret-tool prints over SSH or in a container with no session bus.
    let tool = script(
        directory.path(),
        r#"echo "Cannot autolaunch D-Bus without X11 \$DISPLAY" >&2; exit 1"#,
    );
    let error = SecretServiceStore::open_with_program(tool).expect_err("refused");
    match error {
        SecretStoreError::Unavailable { reason } => assert!(reason.contains("D-Bus"), "{reason}"),
        other => panic!("expected Unavailable, got {other:?}"),
    }
}

/// The real `secret-tool` on Fedora 44 exits 0 after "Cannot create an item
/// in a locked collection". The adapter must still report the failure.
#[test]
fn a_failure_reported_only_on_stderr_is_still_a_failure() {
    let _scripts = exclusive_scripts();
    let directory = TempDir::new().expect("temporary directory");
    let tool = script(
        directory.path(),
        r#"case "$1" in lookup) exit 0 ;; *) cat >/dev/null; echo "secret-tool: Cannot create an item in a locked collection" >&2; exit 0 ;; esac"#,
    );
    let store = SecretServiceStore::open_with_program(tool).expect("probe passes");
    let reference = SecretRef::for_server(identity::ServerId::new(), CredentialSlot::AuthToken);
    assert!(store
        .get(&reference)
        .expect("a silent exit-0 lookup is a miss")
        .is_none());
    let error = store
        .put(&reference, &SecretString::new("lost"))
        .expect_err("refused");
    assert!(format!("{error}").contains("locked collection"), "{error}");
}

/// A write that claims success but does not persist is caught by read-back.
#[test]
fn a_write_that_does_not_persist_is_an_error() {
    let _scripts = exclusive_scripts();
    let directory = TempDir::new().expect("temporary directory");
    let tool = script(
        directory.path(),
        r#"[ "$1" = store ] && cat >/dev/null; exit 0"#,
    );
    let store = SecretServiceStore::open_with_program(tool).expect("probe passes");
    let reference = SecretRef::for_server(identity::ServerId::new(), CredentialSlot::AuthToken);
    assert!(store.put(&reference, &SecretString::new("gone")).is_err());
    assert!(
        store.put(&reference, &SecretString::new("")).is_err(),
        "empty is refused"
    );
}

#[test]
fn a_failure_after_open_is_reported_without_secret_material() {
    let _scripts = exclusive_scripts();
    let directory = TempDir::new().expect("temporary directory");
    // Lookups work (the probe passes) but the collection refuses writes, as a
    // locked keyring whose unlock prompt was dismissed does.
    let tool = script(
        directory.path(),
        r#"case "$1" in lookup) exit 1 ;; *) cat >/dev/null; echo "Cannot create an item in a locked collection" >&2; exit 1 ;; esac"#,
    );
    let store = SecretServiceStore::open_with_program(tool).expect("probe passes");
    let reference = SecretRef::for_server(identity::ServerId::new(), CredentialSlot::AuthToken);
    let error = store
        .put(&reference, &SecretString::new("do-not-echo"))
        .expect_err("refused");
    let rendered = format!("{error} {error:?}");
    assert!(rendered.contains("locked collection"), "{rendered}");
    assert!(!rendered.contains("do-not-echo"));
}

#[test]
fn a_hung_secret_tool_times_out_as_unavailable() {
    let _scripts = exclusive_scripts();
    let directory = TempDir::new().expect("temporary directory");
    let tool = script(directory.path(), "sleep 5");
    let store = SecretServiceStore {
        program: tool,
        timeout: std::time::Duration::from_millis(200),
    };
    let reference = SecretRef::for_server(identity::ServerId::new(), CredentialSlot::AuthToken);

    let started = std::time::Instant::now();
    let error = store.get(&reference).expect_err("a hung tool must fail");
    assert!(
        started.elapsed() < std::time::Duration::from_secs(4),
        "the call was not bounded: {:?}",
        started.elapsed()
    );
    assert!(
        matches!(error, SecretStoreError::Unavailable { .. }),
        "expected Unavailable, got {error:?}"
    );
}
#[test]
fn a_put_times_out_when_the_child_never_reads_stdin() {
    let _scripts = exclusive_scripts();
    let directory = TempDir::new().expect("temporary directory");
    let tool = script(
        directory.path(),
        r#"case "$1" in lookup) exit 1 ;; store) sleep 5 ;; esac"#,
    );
    let store = SecretServiceStore {
        program: tool,
        timeout: std::time::Duration::from_millis(200),
    };
    let reference = SecretRef::for_server(identity::ServerId::new(), CredentialSlot::AuthToken);
    // Larger than any pipe buffer, so the write itself blocks until the
    // deadline kills the child instead of completing into the kernel buffer.
    let secret = SecretString::new("x".repeat(1 << 20));
    let started = std::time::Instant::now();
    let error = store
        .put(&reference, &secret)
        .expect_err("a blocked write must fail");
    assert!(
        started.elapsed() < std::time::Duration::from_secs(4),
        "the write was not bounded: {:?}",
        started.elapsed()
    );
    assert!(
        matches!(error, SecretStoreError::Unavailable { .. }),
        "{error:?}"
    );
}

#[test]
fn a_lookup_times_out_when_a_grandchild_holds_the_pipes() {
    let _scripts = exclusive_scripts();
    let directory = TempDir::new().expect("temporary directory");
    // The child exits at once, but the background grandchild inherits its
    // stdout/stderr pipes, so draining them would block past the deadline.
    let tool = script(directory.path(), "sleep 2 & exit 0");
    let store = SecretServiceStore {
        program: tool,
        timeout: std::time::Duration::from_millis(200),
    };
    let reference = SecretRef::for_server(identity::ServerId::new(), CredentialSlot::AuthToken);
    let started = std::time::Instant::now();
    let error = store.get(&reference).expect_err("held pipes must fail");
    assert!(
        started.elapsed() < std::time::Duration::from_secs(4),
        "the drain was not bounded: {:?}",
        started.elapsed()
    );
    assert!(
        matches!(error, SecretStoreError::Unavailable { .. }),
        "{error:?}"
    );
}

/// Talks to the real session keyring. Opt-in, because it writes (and then
/// removes) one item in the user's default collection:
/// `SANDCAT_SECRET_SERVICE_TEST=1 cargo test -p platform-api secret_service`.
#[test]
fn the_session_secret_service_round_trips_when_opted_in() {
    let _scripts = exclusive_scripts();
    if std::env::var_os("SANDCAT_SECRET_SERVICE_TEST").is_none() {
        eprintln!("skipped: set SANDCAT_SECRET_SERVICE_TEST=1 to use the session keyring");
        return;
    }
    let store = SecretServiceStore::open().expect("the session Secret Service is usable");
    let reference = SecretRef::for_server(identity::ServerId::new(), CredentialSlot::AuthToken);
    store
        .put(&reference, &SecretString::new("capability-check"))
        .expect("write");
    assert_eq!(
        store
            .get(&reference)
            .expect("read")
            .map(|s| s.expose().to_owned()),
        Some("capability-check".to_owned())
    );
    assert!(store.delete(&reference).expect("delete"));
    assert!(store.get(&reference).expect("read").is_none());
}
