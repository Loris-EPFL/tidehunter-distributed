//! One holder per generation: two copies of one authority directory reserve the
//! same generation from their own manifests, so only the owners can tell them
//! apart. Every ordering here is forced by a hook or a held connection.

use parking_lot::Mutex;
use std::path::Path;
use std::sync::mpsc;
use std::time::Instant;

use super::super::super::hooks::OpenHooks;
use super::super::super::pipeline_tests::Fixture;
use super::super::super::write_core::write::owner_pin::on_owner;
use super::super::super::{RemoteDatabase, authority_lifecycle};
use super::{Proxy, put, wait_until};
use crate::distributed::storage::LocalDbError;
use crate::distributed::tcp::{Client, TcpError};
use crate::distributed::test_bounds::PROGRESS_CAP;
use crate::key_shape::{KeyShape, KeySpace, KeyType};

const ELSEWHERE: &str = "this database is open elsewhere, from a copy of its directory";

fn fixture(name: &str, owners: usize) -> Fixture {
    Fixture::new_with_root(
        tempdir::TempDir::new(name).expect("a temp directory"),
        owners,
        64,
        KeyShape::new_single(4, 1, KeyType::uniform(1)),
        2,
        |_| {},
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

/// Write key `owner` through each owner, so the database has served, and close.
fn serve_once(fixture: &Fixture, path: &Path, value: u8) {
    let db = RemoteDatabase::open_local_live_fixture(path, &fixture.shape, fixture.config.clone())
        .expect("the database opens");
    for owner in 0..fixture.config.endpoints.len() as u32 {
        on_owner(owner, || db.write_batch(vec![put(owner, value)])).expect("a write lands");
    }
    db.shutdown().expect("a clean close");
}

fn value(db: &mut RemoteDatabase, key: u32) -> Option<u8> {
    db.get(KeySpace(0), &key.to_be_bytes())
        .expect("a read")
        .map(|value| value[0])
}

/// A control session to owner `node` at its own address.
fn session(fixture: &Fixture, node: usize, address: &str) -> Client {
    let endpoint = &fixture.config.endpoints[node];
    let mut tls = fixture.config.tls.clone();
    tls.server_name = endpoint.server_name.clone();
    Client::connect(
        address,
        &tls,
        PROGRESS_CAP,
        fixture.config.partition_config(1, endpoint.partition),
        &fixture.shape,
    )
    .expect("the owner serves sessions")
}

fn highest_fenced(fixture: &Fixture, node: usize, address: &str) -> u64 {
    session(fixture, node, address)
        .connected_status()
        .highest_fenced_generation
}

/// What the original does between the copy's reservation and the copy's fence.
#[derive(Clone, Copy, PartialEq)]
enum Original {
    Serves,
    ServesAndCloses,
}

/// How the serving original stops before it opens again.
#[derive(Clone, Copy)]
enum Stop {
    Clean,
    Crash,
}

/// The copy checks the owners and reserves; then the original opens and serves;
/// only then does the copy fence. It is refused, and so is every later open of
/// it, before it can take the database: the original keeps every confirmed
/// write and opens again.
fn a_refused_copy_never_harms_the_original(original_does: Original, stop: Stop) {
    let fixture = fixture("holder-copy", 2);
    let original = fixture.temp.path().join("authority");
    let copy = fixture.temp.path().join("authority-copy");
    serve_once(&fixture, &original, 1);
    copy_dir(&original, &copy);

    let (opened, original_db) = mpsc::sync_channel(1);
    let mut hooks = OpenHooks::local_fixture(false);
    let (path, shape, config) = (
        original.clone(),
        fixture.shape.clone(),
        fixture.config.clone(),
    );
    hooks.on_reservation = Some(Box::new(move || {
        let db = RemoteDatabase::open_local_live_fixture(&path, &shape, config.clone())
            .expect("the original opens");
        for owner in 0..2 {
            on_owner(owner, || db.write_batch(vec![put(10 + owner, 2)]))
                .expect("a confirmed write");
        }
        if original_does == Original::ServesAndCloses {
            db.shutdown().expect("a clean close");
        }
        opened.send(db).expect("the test listens");
    }));
    let error = RemoteDatabase::open_inner_with(
        &copy,
        &fixture.shape,
        fixture.config.clone(),
        crate::metrics::Metrics::new(),
        hooks,
    )
    .map(drop)
    .expect_err("a copy must not take the generation of the original");
    let refusal = match original_does {
        Original::Serves => ELSEWHERE,
        Original::ServesAndCloses => "already fenced or sealed",
    };
    assert!(error.to_string().contains(refusal), "{error}");

    let db = original_db.recv().expect("the original opened");
    for _ in 0..3 {
        let error =
            RemoteDatabase::open_local_live_fixture(&copy, &fixture.shape, fixture.config.clone())
                .map(drop)
                .expect_err("the copy started again is behind the owners");
        assert!(
            error
                .to_string()
                .contains("exceeds the allocated generation"),
            "{error}"
        );
    }
    if original_does == Original::Serves {
        for owner in 0..2 {
            on_owner(owner, || db.write_batch(vec![put(12 + owner, 3)]))
                .expect("the original still writes");
        }
        match stop {
            Stop::Clean => db.shutdown().expect("a clean close"),
            Stop::Crash => db.poison(&LocalDbError::new("injected crash")),
        }
    }
    drop(db);
    let mut reopened =
        RemoteDatabase::open_local_live_fixture(&original, &fixture.shape, fixture.config.clone())
            .expect("the original reopens");
    for (key, expected) in [(0, 1), (1, 1), (10, 2), (11, 2)] {
        assert_eq!(value(&mut reopened, key), Some(expected), "key {key}");
    }
    if original_does == Original::Serves {
        for key in [12, 13] {
            assert_eq!(value(&mut reopened, key), Some(3), "key {key}");
        }
    }
}

#[test]
fn a_refused_copy_leaves_the_original_writing_and_closing() {
    a_refused_copy_never_harms_the_original(Original::Serves, Stop::Clean);
}

#[test]
fn a_refused_copy_leaves_the_original_writing_and_crashing() {
    a_refused_copy_never_harms_the_original(Original::Serves, Stop::Crash);
}

#[test]
fn a_copy_that_fences_after_the_original_closed_never_harms_it() {
    a_refused_copy_never_harms_the_original(Original::ServesAndCloses, Stop::Clean);
}

/// Each copy fences one owner first. Both opens are refused by the other owner,
/// neither asks an owner for anything that needs the generation, and the next
/// open of one directory works.
#[test]
fn copies_that_split_the_owners_both_fail_and_the_next_open_works() {
    let mut fixture = fixture("holder-split", 2);
    let direct: Vec<String> = fixture
        .config
        .endpoints
        .iter()
        .map(|endpoint| endpoint.address.clone())
        .collect();
    // A second database of the same owners, whose authority names a proxy of
    // each, so that single connections can be held.
    let proxies: Vec<Proxy> = direct.iter().cloned().map(Proxy::start).collect();
    for (endpoint, proxy) in fixture.config.endpoints.iter_mut().zip(&proxies) {
        endpoint.address = proxy.address.clone();
    }
    fixture.config.storage.database = [0; 16];
    let original = fixture.temp.path().join("authority-proxied");
    let copy = fixture.temp.path().join("authority-copy");
    authority_lifecycle::provision_for_test(&original, &fixture.shape, &mut fixture.config)
        .expect("the owners provision the database");
    serve_once(&fixture, &original, 1);
    copy_dir(&original, &copy);
    let generation = highest_fenced(&fixture, 0, &direct[0]) + 1;
    let owners: Vec<_> = fixture
        .hosts
        .iter()
        .map(|host| {
            host.database(&fixture.config.storage.database)
                .expect("the owner serves the database")
        })
        .collect();
    for owner in &owners {
        owner.take_recorded_requests_for_test();
    }

    let (reserved_tx, reserved) = mpsc::sync_channel(2);
    let mut resume = Vec::new();
    let mut opens = Vec::new();
    // Per open and owner: the connections it made before its reservation.
    let mut sessions = Vec::new();
    for path in [&original, &copy] {
        let before: Vec<usize> = proxies.iter().map(Proxy::arrived).collect();
        let (resume_tx, resume_rx) = mpsc::sync_channel::<()>(1);
        resume.push(resume_tx);
        let (path, shape, config, reserved_tx) = (
            path.clone(),
            fixture.shape.clone(),
            fixture.config.clone(),
            reserved_tx.clone(),
        );
        opens.push(std::thread::spawn(move || {
            let mut hooks = OpenHooks::local_fixture(false);
            let resume_rx = Mutex::new(resume_rx);
            hooks.on_reservation = Some(Box::new(move || {
                reserved_tx.send(()).expect("the test listens");
                resume_rx.lock().recv().expect("the test resumes");
            }));
            RemoteDatabase::open_inner_with(
                &path,
                &shape,
                config,
                crate::metrics::Metrics::new(),
                hooks,
            )
            .map(drop)
            .map_err(|error| error.to_string())
        }));
        reserved
            .recv_timeout(PROGRESS_CAP)
            .expect("the open reserves");
        sessions.push(
            before
                .into_iter()
                .zip(&proxies)
                .map(|(from, proxy)| from..proxy.arrived())
                .collect::<Vec<_>>(),
        );
    }
    // The original's fence to owner 1 and the copy's to owner 0 are held, so
    // each fences its other owner first.
    proxies[1].hold(sessions[0][1].clone());
    proxies[0].hold(sessions[1][0].clone());
    for resume in &resume {
        resume.send(()).expect("the open waits");
    }
    let deadline = Instant::now() + PROGRESS_CAP;
    wait_until(deadline, "each open to fence one owner", || {
        (0..2).all(|owner| highest_fenced(&fixture, owner, &direct[owner]) == generation)
    });
    for proxy in &proxies {
        proxy.hold(0..0);
    }
    for open in opens {
        let error = open
            .join()
            .expect("the open did not panic")
            .expect_err("neither copy holds every owner");
        assert!(error.contains(ELSEWHERE), "{error}");
    }
    // One open was fenced by each owner, so each owner also saw an open that
    // went no further than its fences: no lease, adoption, export, seal or
    // retirement left either of them.
    for owner in &owners {
        let asked = owner.take_recorded_requests_for_test();
        assert!(asked.contains(&"fence"), "control: {asked:?}");
        for request in asked {
            assert!(
                [
                    "status",
                    "session_probe",
                    "fence",
                    "inventory_page",
                    "live_target_stats",
                ]
                .contains(&request),
                "a refused open asked for {request}"
            );
        }
    }

    // An open refuses accepted data in a generation its authority never served,
    // so this also shows that neither copy wrote.
    let mut db =
        RemoteDatabase::open_local_live_fixture(&original, &fixture.shape, fixture.config.clone())
            .expect("the next open of one directory works at once");
    assert_eq!(db.epoch(), generation + 1);
    for owner in 0..2 {
        assert_eq!(value(&mut db, owner), Some(1));
        on_owner(owner, || db.write_batch(vec![put(20 + owner, 4)])).expect("a write");
    }
}

/// The owners apply the fence and the replies are lost: the same open repeats
/// it with the same holder and goes on.
#[test]
fn a_lost_fence_reply_is_repeated_by_the_same_open() {
    let fixture = fixture("holder-lost-reply", 2);
    let path = fixture.temp.path().join("authority");
    serve_once(&fixture, &path, 1);
    let mut hooks = OpenHooks::local_fixture(false);
    hooks.lose_fence_replies = true;
    let mut db = RemoteDatabase::open_inner_with(
        &path,
        &fixture.shape,
        fixture.config.clone(),
        crate::metrics::Metrics::new(),
        hooks,
    )
    .expect("the repeated fences are answered");
    for owner in 0..2 {
        assert_eq!(value(&mut db, owner), Some(1));
        on_owner(owner, || db.write_batch(vec![put(30 + owner, 5)])).expect("a write");
    }
    db.shutdown().expect("a clean close");
}

/// The owner answers a repeated fence of the holder on any session and refuses
/// every other holder. A restarted owner refuses both: it holds no log of the
/// generation, so it has no holder to remember.
#[test]
fn a_generation_answers_only_its_holder_and_nobody_after_a_restart() {
    let mut fixture = fixture("holder-restart", 1);
    let address = fixture.config.endpoints[0].address.clone();
    let holder = [7; 16];
    let refusal = |result: Result<_, TcpError>| {
        result
            .map(drop)
            .expect_err("the fence is refused")
            .to_string()
    };
    session(&fixture, 0, &address)
        .fence_to(1, holder, Vec::new())
        .expect("the first fence");
    session(&fixture, 0, &address)
        .fence_to(1, holder, Vec::new())
        .expect("the holder repeats it on a new session");
    let error = refusal(session(&fixture, 0, &address).fence_to(1, [8; 16], Vec::new()));
    assert!(error.contains(ELSEWHERE), "{error}");

    fixture.stop_owners();
    fixture.restart_owners().expect("the owner restarts");
    for holder in [holder, [8; 16]] {
        let error = refusal(session(&fixture, 0, &address).fence_to(1, holder, Vec::new()));
        assert!(error.contains("already fenced or sealed"), "{error}");
    }
}
