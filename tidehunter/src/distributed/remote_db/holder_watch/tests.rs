//! The holder watch end to end over fixture owners: a takeover fails the old
//! open at once, and nothing else does.
//!
//! Waits follow an observable event (the fail-stop flag, a check count) under a
//! bounded cap.

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use super::super::pipeline_tests::Fixture;
use super::super::write_core::write::owner_pin::on_owner;
use super::super::{ConcurrentRemoteDatabase, RemoteDatabase, authority_lifecycle};
use super::{CHECK_PAUSE, CheckHook, HolderWatch};
use crate::distributed::codec::Mutation;
use crate::distributed::test_bounds::PROGRESS_CAP;
use crate::key_shape::{KeyShape, KeySpace, KeyType};

mod fencing;
mod pause;
mod proxy;

use proxy::Proxy;

fn put(key: u32, value: u8) -> Mutation {
    Mutation::Put {
        keyspace: KeySpace(0),
        key: key.to_be_bytes().to_vec().into(),
        value: vec![value; 32].into(),
    }
}

fn fixture(
    name: &str,
    owners: usize,
    configure: fn(&mut super::super::RemoteDatabaseConfig),
) -> Fixture {
    Fixture::new_with_root(
        tempdir::TempDir::new(name).expect("a temp directory"),
        owners,
        64,
        KeyShape::new_single(4, 1, KeyType::uniform(1)),
        2,
        configure,
        |_| {},
    )
}

/// Copy an authority directory, keeping the private modes it requires.
fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir(to).expect("a new directory");
    let mode = std::fs::metadata(from).expect("the source").permissions();
    std::fs::set_permissions(to, mode).expect("the source mode");
    for entry in std::fs::read_dir(from).expect("the source") {
        let entry = entry.expect("a directory entry");
        let target = to.join(entry.file_name());
        if entry.file_type().expect("a file type").is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).expect("a file copy");
        }
    }
}

/// Count the namespaces of `configfs` whose fixture `write_protect` is set.
fn protected_namespaces(configfs: &Path) -> usize {
    let Ok(subsystems) = std::fs::read_dir(configfs.join("subsystems")) else {
        return 0;
    };
    let mut protected = 0;
    for subsystem in subsystems.flatten() {
        let Ok(namespaces) = std::fs::read_dir(subsystem.path().join("namespaces")) else {
            continue;
        };
        for namespace in namespaces.flatten() {
            let attribute = namespace.path().join("write_protect");
            if std::fs::read_to_string(&attribute).is_ok_and(|value| value.trim() == "1") {
                protected += 1;
            }
        }
    }
    protected
}

/// Wait for `ready` under the shared cap. The test passes because the event
/// happened, never because time passed.
fn wait_until(deadline: Instant, what: &str, mut ready: impl FnMut() -> bool) {
    while !ready() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::yield_now();
    }
}

/// A hook that sends every check and counts them.
fn counting_checks() -> (Arc<AtomicUsize>, CheckHook) {
    let checks = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&checks);
    let hook: CheckHook = Arc::new(move |_| {
        counted.fetch_add(1, Ordering::SeqCst);
        true
    });
    (checks, hook)
}

/// A newer fence on one owner fails the old open at its next check, after the
/// fence write-protected that owner's files.
#[test]
fn a_takeover_fails_the_database_and_write_protects_the_owner() {
    let fixture = fixture("holder-takeover", 2, |_| {});
    let path = fixture.temp.path().join("authority");
    let db = RemoteDatabase::open_local_live_fixture(&path, &fixture.shape, fixture.config.clone())
        .expect("the database opens");
    for owner in 0..2u32 {
        on_owner(owner, || db.write_batch(vec![put(owner, 1)])).expect("a write lands");
    }
    fixture.fence_owner(1, db.epoch() + 1);
    let fenced = fixture.host_configs[1].root.with_extension("configfs");
    assert!(
        protected_namespaces(&fenced) > 0,
        "the fence protected the files before it answered"
    );
    let untouched = fixture.host_configs[0].root.with_extension("configfs");
    assert_eq!(protected_namespaces(&untouched), 0);
    let deadline = Instant::now() + PROGRESS_CAP;
    wait_until(deadline, "the watch to learn of the takeover", || {
        db.core.concurrent_failure.load(Ordering::Acquire)
    });
    let error = on_owner(1, || db.write_batch(vec![put(3, 2)]))
        .expect_err("a superseded open writes nothing more");
    assert!(
        error
            .to_string()
            .contains("owner partition 1 no longer holds this open's generation"),
        "the write names the owner that answered no: {error}"
    );
}

/// An owner that answers no check, then none on a new connection, never fails
/// the database: the watch asks again for as long as it takes, and then still
/// learns of a takeover.
#[test]
fn unanswered_checks_never_fail_the_database() {
    // The configured timeout bounds one check and one reconnect.
    let mut fixture = fixture("holder-unanswered", 1, |config| {
        config.timeout = Duration::from_secs(3);
    });
    // A second database of the same owner, whose authority names the proxy.
    let proxy = Proxy::start(fixture.config.endpoints[0].address.clone());
    fixture.config.endpoints[0].address = proxy.address.clone();
    fixture.config.storage.database = [0; 16];
    let path = fixture.temp.path().join("authority-proxied");
    authority_lifecycle::provision_for_test(&path, &fixture.shape, &mut fixture.config)
        .expect("the owner provisions the database");
    let (checks, hook) = counting_checks();
    let db = RemoteDatabase::open_local_live_fixture_with_check_hook(
        &path,
        &fixture.shape,
        fixture.config.clone(),
        hook,
    )
    .expect("the database opens");
    let asked = || checks.load(Ordering::SeqCst);
    let deadline = Instant::now() + PROGRESS_CAP;
    // On an idle database only the check session sends.
    let cut = proxy.cut_the_senders(|| {
        let seen = asked();
        wait_until(deadline, "two checks", || asked() >= seen + 2);
    });
    assert_eq!(cut, 1, "premise: the check session is cut");
    // The cut check, the unanswered reconnect, then a session that answers.
    let seen = asked();
    wait_until(deadline, "checks after the unanswered reconnect", || {
        asked() >= seen + 4
    });
    db.ensure_healthy().expect("silence fails nothing");
    on_owner(0, || db.write_batch(vec![put(1, 1)])).expect("the database writes");
    fixture.fence_owner(0, db.epoch() + 1);
    wait_until(deadline, "the watch to learn of the takeover", || {
        db.core.concurrent_failure.load(Ordering::Acquire)
    });
}

/// A clean close stops the watch before it seals: a sealed generation has no
/// holder, and a check answered after the Seal would fail the close.
#[test]
fn a_clean_close_asks_no_owner_once_it_began() {
    let fixture = fixture("holder-close", 2, |_| {});
    let path = fixture.temp.path().join("authority");
    let (checks, hook) = counting_checks();
    let db = RemoteDatabase::open_local_live_fixture_with_check_hook(
        &path,
        &fixture.shape,
        fixture.config.clone(),
        hook,
    )
    .expect("the database opens");
    let core = Arc::clone(&db.core);
    std::thread::scope(|scope| {
        for owner in 0..2u32 {
            let db = &db;
            scope.spawn(move || {
                for write in 0..200 {
                    on_owner(owner, || db.write_batch(vec![put(write * 2 + owner, 1)]))
                        .expect("a write under load");
                }
            });
        }
    });
    let (checkpointing_tx, checkpointing_rx) = std::sync::mpsc::sync_channel(1);
    let (resume_tx, resume_rx) = std::sync::mpsc::sync_channel(1);
    core.test_hooks.lock().checkpoint_pause = Some((checkpointing_tx, resume_rx));
    let concurrent = ConcurrentRemoteDatabase::new(db).expect("the concurrent facade opens");
    let shutdown = std::thread::spawn(move || concurrent.shutdown());
    checkpointing_rx
        .recv_timeout(PROGRESS_CAP)
        .expect("the shutdown never reached its check-point");
    let asked = checks.load(Ordering::SeqCst);
    // Longer than the pause between checks: a running watch would ask again.
    std::thread::sleep(CHECK_PAUSE * 2);
    assert_eq!(
        checks.load(Ordering::SeqCst),
        asked,
        "no owner is asked once the close began"
    );
    resume_tx.send(()).expect("the shutdown thread is live");
    shutdown
        .join()
        .expect("the shutdown thread panicked")
        .expect("the shutdown completes");
    assert!(!core.concurrent_failure.load(Ordering::Acquire));
}

#[test]
fn open_asks_every_owner_at_once() {
    let fixture = Fixture::new();
    let path = fixture.temp.path().join("authority");
    let db = RemoteDatabase::open_local_live_fixture(&path, &fixture.shape, fixture.config.clone())
        .expect("the database opens");
    let tls = fixture.config.tls.client_config_with_identity().unwrap();
    let mut targets = super::targets(&fixture.config, &tls, &fixture.shape);
    // Each session waits until the other owner's session has started. A serial
    // sweep reports the missing partner instead of the owner's answer.
    let (first, first_started) = std::sync::mpsc::sync_channel(1);
    let (second, second_started) = std::sync::mpsc::sync_channel(1);
    for (target, (started, other)) in targets
        .iter_mut()
        .zip([(first, second_started), (second, first_started)])
    {
        let connect = std::mem::replace(
            &mut target.connect,
            Box::new(|_, _| unreachable!("replaced below")),
        );
        target.connect = Box::new(move |stop, within| {
            started.send(()).expect("the other session listens");
            other.recv_timeout(PROGRESS_CAP).map_err(|_| {
                crate::distributed::tcp::TcpError::with_kind(
                    std::io::ErrorKind::TimedOut,
                    "no partner session",
                )
            })?;
            connect(stop, within)
        });
    }
    // Another open than the holder is told no by every owner, and the first one
    // in endpoint order names the error.
    let error = HolderWatch::start(targets, db.epoch(), [9; 16], db.core.clone(), None)
        .err()
        .expect("another open is refused");
    assert!(
        error
            .to_string()
            .contains("owner partition 0 no longer holds this open's generation"),
        "{error}"
    );
}
