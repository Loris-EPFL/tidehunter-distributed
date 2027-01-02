//! An open that would drop confirmed writes is refused until the configuration
//! names the loss; a crashed coordinator is not refused. Helpers are the
//! parent's.

use super::*;
use crate::db::DbError;
use crate::distributed::db::Db;
use crate::distributed::remote_db::RemoteDatabaseConfig;
use crate::distributed::remote_db::durable_cut::{
    CONFIRMED, REFUSED, confirmed_mark, mark_confirmed, mark_refused,
};
use crate::distributed::remote_db::fencing_generations::read_authority_manifest;
use crate::distributed::remote_db::manifest::MANIFEST;
use crate::distributed::remote_db::sealed_space_tests::wait_given_back;
use crate::distributed::storage::LostWrites;
use std::path::PathBuf;

/// Fail-stops `db` while owner 0 holds version 1 and cannot write it out, below
/// `confirmed` writes of the other owners.
fn stop_with_a_batch_unwritten(db: RemoteDatabase, confirmed: u32) {
    let core = Arc::clone(&db.core);
    on_owner(0, || core.write(vec![put(999, 1)])).unwrap();
    let mut stalled = core.clients[0].client.lock();
    let held = spawn_write(&core, 0, vec![put(1000, 1)]);
    wait_for("the held version is allocated", || {
        core.next_sequence() == 2
    });
    for key in 2000..2000 + confirmed {
        on_owner(1 + key % 4, || core.write(vec![put(key, 1)])).unwrap();
    }
    // Its write at the stop fails, as to a target that was revoked.
    stalled.leased_test_crash();
    core.begin_failure(&LocalDbError::new("test: failure"));
    core.finish_failure();
    drop(stalled);
    assert!(held.recv_timeout(WAIT).unwrap().is_err());
    assert!(db.shutdown().is_err());
}

fn refusal(fixture: &Fixture, accept: Option<LostWrites>) -> Option<LostWrites> {
    let mut config = fixture.config.clone();
    config.accept_lost_writes = accept;
    let error = fixture.try_open_with(config).err().expect("a refused open");
    assert!(error.to_string().contains("open refused"), "{error}");
    error.lost_writes()
}

#[test]
fn an_open_that_would_drop_confirmed_writes_is_refused_until_named() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let lost = LostWrites {
        epoch: db.epoch(),
        first: 1,
        last: 21,
    };
    stop_with_a_batch_unwritten(db, 20);
    assert_eq!(refusal(&fixture, None), Some(lost));
    let manifest = fixture.temp.path().join("authority").join(MANIFEST);
    let next_generation = || read_authority_manifest(&manifest).unwrap().next_generation;
    let reserved = next_generation();
    // The refused open stored only its loss: the next one refuses with it
    // before it fences, and uses up no generation.
    assert_eq!(refusal(&fixture, None), Some(lost));
    assert_eq!(next_generation(), reserved);
    // Another loss than the named one is not accepted.
    let other = LostWrites {
        last: lost.last - 1,
        ..lost
    };
    assert_eq!(refusal(&fixture, Some(other)), Some(lost));

    let mut config = fixture.config.clone();
    config.accept_lost_writes = Some(lost);
    let mut accepted = fixture
        .try_open_with(config.clone())
        .expect("the named loss");
    assert_eq!(accepted.recovery_stats().cut_below_confirmed, 21);
    assert_eq!(value(&mut accepted, 999), Some(vec![1; 32]));
    assert_eq!(value(&mut accepted, 2000), None);
    accepted.shutdown().unwrap();
    drop(accepted);

    // The loss is behind: the database opens with the setting and without it.
    for config in [config, fixture.config.clone()] {
        let reopened = fixture.try_open_with(config).expect("an open after it");
        assert_eq!(reopened.recovery_stats().cut_below_confirmed, 0);
        reopened.shutdown().unwrap();
    }
}

/// A refused open fences, so the owners give back the blocks above the sealed
/// ends before anyone accepts the loss: what recovery and the accepting open
/// read lies below them.
#[test]
fn giving_blocks_back_during_a_refused_open_loses_nothing() {
    let fixture = Fixture::new();
    let db = fixture.open();
    let lost = LostWrites {
        epoch: db.epoch(),
        first: 1,
        last: 21,
    };
    stop_with_a_batch_unwritten(db, 20);
    assert_eq!(refusal(&fixture, None), Some(lost));
    wait_given_back(&fixture);

    let mut config = fixture.config.clone();
    config.accept_lost_writes = Some(lost);
    let mut accepted = fixture.try_open_with(config).expect("the named loss");
    assert_eq!(accepted.recovery_stats().cut_below_confirmed, 21);
    assert_eq!(value(&mut accepted, 999), Some(vec![1; 32]));
    assert_eq!(value(&mut accepted, 2000), None);
    wait_given_back(&fixture);
    accepted.shutdown().unwrap();
    drop(accepted);
    let mut reopened = fixture.open();
    assert_eq!(value(&mut reopened, 999), Some(vec![1; 32]));
    reopened.shutdown().unwrap();
}

/// A refusal from the record fences no server: with the writes all there, as
/// after a repair, deleting the record lets the next open look and serve.
#[test]
fn a_recorded_refusal_is_checked_again_once_its_record_is_deleted() {
    let fixture = Fixture::new();
    let db = fixture.open();
    on_owner(0, || db.core.write(vec![put(1, 3)])).unwrap();
    db.shutdown().unwrap();
    drop(db);
    let root = fixture.temp.path().join("authority");
    let lost = LostWrites {
        epoch: 1,
        first: 1,
        last: 2,
    };
    mark_refused(&root, lost).unwrap();

    let error = fixture
        .try_open_with(fixture.config.clone())
        .err()
        .expect("refused from the record");
    assert_eq!(error.lost_writes(), Some(lost));
    let record = root.join(REFUSED);
    let text = error.to_string();
    assert!(
        text.starts_with("open refused before it fences any server")
            && text.contains(&format!("delete {}", record.display())),
        "{text}"
    );
    std::fs::remove_file(record).unwrap();
    let mut db = fixture.open();
    assert_eq!(value(&mut db, 1), Some(vec![3; 32]));
    db.shutdown().unwrap();
}

/// Runs `run` on a thread of its own and hands out its result.
fn call<T: Send + 'static>(run: impl FnOnce() -> T + Send + 'static) -> mpsc::Receiver<T> {
    let (sender, receiver) = mpsc::sync_channel(1);
    thread::spawn(move || drop(sender.send(run())));
    receiver
}

type Calls = Vec<mpsc::Receiver<Result<(), String>>>;

fn text(error: DbError) -> String {
    format!("{error:?}")
}

/// What an application needs to open the database of a fixture.
#[derive(serde::Serialize, serde::Deserialize)]
struct Application {
    authority: PathBuf,
    shape: KeyShape,
    config: RemoteDatabaseConfig,
}

impl Application {
    fn of(fixture: &Fixture) -> Self {
        Self {
            authority: fixture.authority(),
            shape: fixture.shape.clone(),
            config: fixture.config.clone(),
        }
    }

    fn open(&self) -> Arc<Db> {
        Db::open_remote_local_fixture(&self.authority, self.shape.clone(), self.config.clone())
            .unwrap()
    }
}

/// A database whose owner 0 holds one batch it will never write and whose
/// owner 1 confirmed writes above it.
struct Held {
    db: Arc<Db>,
    core: Arc<WriteCore>,
    /// The calls that wait for owner 0.
    calls: Calls,
    confirmed: BatchVersion,
}

/// `failed` runs on a calling thread before its error is handed out. The
/// returned closure makes owner 0 report the failed write.
fn hold_owner_0(
    application: &Application,
    confirmed_puts: u32,
    failed: fn(),
) -> (Held, impl FnOnce() + use<>) {
    let db = application.open();
    let core = Arc::clone(db.remote_for_test().write_core());
    let put_on = |owner: u32, key: u32| {
        let db = Arc::clone(&db);
        call(move || {
            on_owner(owner, || {
                db.insert(KeySpace(0), key.to_be_bytes().to_vec(), vec![7; 32])
            })
            .map_err(text)
            .inspect_err(|_| failed())
        })
    };
    let frame = {
        let mut client = core.clients[0].client.lock();
        client.leased_test_fail_write(-libc::EIO);
        client.leased_test_hold(HeldWrite::Frame(0))
    };
    let in_flight = put_on(0, 1);
    wait_for("owner 0's frame is in flight", || {
        core.clients[0].client.lock().leased_test_slots_len() == 1
    });
    // One frame at a time: this one stays with the worker.
    let formed = core.clients[0].accounting.formed_groups.lock().len();
    let queued = put_on(0, 2);
    wait_for("owner 0's second batch is formed", || {
        core.clients[0].accounting.formed_groups.lock().len() == formed + 1
    });
    for key in 10..10 + confirmed_puts {
        put_on(1, key).recv_timeout(WAIT).unwrap().unwrap();
    }
    let confirmed = version(&core, core.next_sequence() - 1);
    let failing = Arc::clone(&core);
    let held = Held {
        db,
        core,
        calls: vec![in_flight, queued],
        confirmed,
    };
    (held, move || {
        failing.clients[0].client.lock().leased_test_release(frame);
    })
}

/// [`hold_owner_0`], then the failed write, with the fail-stop that follows
/// parked before it records what was confirmed.
fn stop_parked_before_the_record(fixture: &Fixture) -> (Held, mpsc::SyncSender<()>) {
    let (held, fail) = hold_owner_0(&Application::of(fixture), 3, || {});
    let (hook, entered, resume) = gate();
    held.core.test_hooks.lock().before_confirmed_mark = Some(hook);
    fail();
    entered.recv_timeout(WAIT).unwrap();
    (held, resume)
}

fn one_frame_at_a_time() -> Fixture {
    Fixture::new_with_config(128, shape(), 2, |config| {
        config.live_nvme.leased_write_window = Some(1);
    })
}

/// An application may exit on its first error: no call returns one before the
/// confirmed versions are on disk, so the next open still refuses the loss.
#[test]
fn no_error_leaves_before_the_confirmed_versions_are_recorded() {
    let fixture = one_frame_at_a_time();
    let (held, resume) = stop_parked_before_the_record(&fixture);
    let Held {
        db,
        core,
        mut calls,
        confirmed,
    } = held;
    drop(core);
    // Calls made after the failure are refused at once, and wait as well.
    let late = Arc::clone(&db);
    calls.push(call(move || {
        late.insert(KeySpace(0), 3u32.to_be_bytes().to_vec(), vec![1; 32])
            .map_err(text)
    }));
    let reader = Arc::clone(&db);
    calls.push(call(move || {
        reader
            .get(KeySpace(0), &10u32.to_be_bytes())
            .map(drop)
            .map_err(text)
    }));
    let flusher = Arc::clone(&db);
    calls.push(call(move || flusher.flush().map_err(text)));
    // Shorter than the bound of the wait: nothing may arrive while parked.
    for (index, call) in calls.iter().enumerate() {
        let early = call.recv_timeout(Duration::from_millis(100));
        assert!(early.is_err(), "call {index} returned {early:?}");
    }
    resume.send(()).unwrap();
    for (index, call) in calls.iter().enumerate() {
        let error = call.recv_timeout(WAIT).unwrap().unwrap_err();
        assert!(!error.contains("not recorded"), "call {index}: {error}");
    }
    assert_eq!(
        confirmed_mark(&fixture.authority()).unwrap(),
        Some(confirmed)
    );
    drop(db);
    let lost = refusal(&fixture, None).expect("the confirmed writes are reported");
    assert_eq!(lost.last, confirmed.sequence);
}

/// A disk that hangs holds no caller: the errors arrive after the bound of the
/// wait and say that the record is not on disk.
#[test]
fn errors_say_when_the_confirmed_versions_are_not_recorded() {
    let fixture = one_frame_at_a_time();
    let (held, resume) = stop_parked_before_the_record(&fixture);
    let Held {
        db,
        calls,
        confirmed,
        ..
    } = held;
    for call in &calls {
        let error = call.recv_timeout(WAIT).unwrap().unwrap_err();
        assert!(error.contains("not recorded on disk"), "{error}");
    }
    assert_eq!(confirmed_mark(&fixture.authority()).unwrap(), None);
    // The disk answers after all.
    resume.send(()).unwrap();
    wait_for("the record arrives", || {
        confirmed_mark(&fixture.authority()).unwrap() == Some(confirmed)
    });
    drop(db);
}

const APPLICATION_CHILD: &str = "distributed::remote_db::write_core::scenario_tests::lost_writes::application_that_exits_on_its_first_error";
const APPLICATION_DIRECTORY: &str = "TH_EXIT_ON_ERROR";
const APPLICATION_PUTS: &str = "TH_EXIT_ON_ERROR_PUTS";
const EXITED_ON_ERROR: i32 = 7;

#[test]
#[ignore = "subprocess entry point of an_exit_on_the_first_error_loses_no_refusal"]
fn application_that_exits_on_its_first_error() {
    let directory = PathBuf::from(
        std::env::var_os(APPLICATION_DIRECTORY).expect("only run through the parent test"),
    );
    let application: Application =
        serde_json::from_slice(&std::fs::read(directory.join("application.json")).unwrap())
            .unwrap();
    let confirmed_puts = std::env::var(APPLICATION_PUTS).unwrap().parse().unwrap();
    let (held, fail) = hold_owner_0(&application, confirmed_puts, || {
        std::process::exit(EXITED_ON_ERROR)
    });
    std::fs::write(
        directory.join("confirmed"),
        held.confirmed.sequence.to_string(),
    )
    .unwrap();
    let db = Arc::clone(&held.db);
    let reader = call(move || {
        while db.get(KeySpace(0), &10u32.to_be_bytes()).is_ok() {}
        std::process::exit(EXITED_ON_ERROR)
    });
    fail();
    let () = reader.recv_timeout(WAIT).unwrap();
}

/// An application that exits on the first error it gets, whichever call gets
/// it: every later open still refuses to drop the writes it had confirmed.
#[test]
fn an_exit_on_the_first_error_loses_no_refusal() {
    // Few: a child process started by one test holds copies of the descriptors
    // of the tests beside it.
    exit_on_the_first_error(5);
}

#[test]
#[ignore = "fifty application processes; run alone"]
fn an_exit_on_the_first_error_loses_no_refusal_soak() {
    exit_on_the_first_error(50);
}

fn exit_on_the_first_error(rounds: usize) {
    for round in 0..rounds {
        let fixture = one_frame_at_a_time();
        let directory = fixture.temp.path();
        std::fs::write(
            directory.join("application.json"),
            serde_json::to_vec(&Application::of(&fixture)).unwrap(),
        )
        .unwrap();
        let stderr = std::fs::File::create(directory.join("stderr")).unwrap();
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", APPLICATION_CHILD, "--ignored", "--nocapture"])
            .env(APPLICATION_DIRECTORY, directory)
            .env(APPLICATION_PUTS, (1 + round % 4).to_string())
            .stdout(std::process::Stdio::null())
            .stderr(stderr)
            .spawn()
            .unwrap();
        let deadline = std::time::Instant::now() + WAIT;
        let status = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            if std::time::Instant::now() >= deadline {
                child.kill().unwrap();
                child.wait().unwrap();
                panic!("round {round}: the application did not exit");
            }
            thread::sleep(Duration::from_millis(5));
        };
        let said = std::fs::read_to_string(directory.join("stderr")).unwrap();
        assert_eq!(
            status.code(),
            Some(EXITED_ON_ERROR),
            "round {round}: {said}"
        );
        let confirmed: u64 = std::fs::read_to_string(directory.join("confirmed"))
            .unwrap()
            .parse()
            .unwrap();
        let lost = refusal(&fixture, None).map(|lost| lost.last);
        assert_eq!(lost, Some(confirmed), "round {round}");
    }
}

/// A record that cannot be read fails the open and stays.
#[test]
fn an_unreadable_record_of_confirmed_writes_fails_the_open() {
    let fixture = Fixture::new();
    let db = fixture.open();
    on_owner(0, || db.core.write(vec![put(1, 3)])).unwrap();
    db.shutdown().unwrap();
    drop(db);
    let root = fixture.authority();
    mark_confirmed(
        &root,
        BatchVersion {
            epoch: 1,
            sequence: 0,
        },
    )
    .unwrap();
    let record = root.join(CONFIRMED);
    let mut bytes = std::fs::read(&record).unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    std::fs::write(&record, &bytes).unwrap();

    let manifest = root.join(MANIFEST);
    let next_generation = || read_authority_manifest(&manifest).unwrap().next_generation;
    let reserved = next_generation();
    let error = fixture
        .try_open_with(fixture.config.clone())
        .err()
        .expect("refused");
    let text = error.to_string();
    assert!(text.contains(&record.display().to_string()), "{text}");
    assert_eq!(std::fs::read(&record).unwrap(), bytes, "the record stays");
    assert_eq!(
        next_generation(),
        reserved,
        "a refused open reserves no generation"
    );
    std::fs::remove_file(record).unwrap();
    fixture.open().shutdown().unwrap();
}

/// A coordinator that crashed recorded no confirmed version, and its open drops
/// what was above the gap, as an open after a crash of a single process does.
#[test]
fn a_crashed_coordinator_is_not_refused() {
    let fixture = Fixture::new();
    let db = fixture.open();
    db.core.forget_confirmed_for_test();
    stop_with_a_batch_unwritten(db, 1);
    let mut reopened = fixture.open();
    assert_eq!(value(&mut reopened, 999), Some(vec![1; 32]));
    assert_eq!(value(&mut reopened, 2000), None, "above the gap");
    reopened.shutdown().unwrap();
}
