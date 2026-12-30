//! Crash cuts of a stripe copied in log order: a crash, a close, a takeover or
//! a lost owner between its copies and its re-points loses no value, and the
//! next pass finishes the work.

use super::*;
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::thread::JoinHandle;

/// Where a pass parks.
#[derive(Clone, Copy, Debug)]
enum Park {
    /// After its first copies, before any re-point.
    Copy,
    /// While it writes its first re-pointed cell.
    Cell,
}

/// Keys spread over the 16 cells of [`cell_shape`].
fn cell_key(sequence: u64) -> Vec<u8> {
    key((sequence % 16) << 60 | sequence)
}

fn cell_shape() -> KeyShape {
    let mut builder = KeyShapeBuilder::new();
    builder.add_key_space_config("a", 8, 1, KeyType::uniform(16), KeySpaceConfig::new());
    builder.add_key_space_config(
        "s",
        8,
        1,
        KeyType::uniform(1),
        KeySpaceConfig::new().with_relocation_filter(|_: &[u8], _: &[u8]| Decision::StopRelocation),
    );
    builder.build()
}

const KEYS: u64 = 64;

fn write(db: &Arc<Db>, sequence: u64, value: u64) {
    let mut batch = db.write_batch();
    batch.write(db.ks("a"), cell_key(sequence), fill_value(value));
    batch.commit().expect("write");
}

/// [`KEYS`] values below the target of a pass, dead records and the Stop.
fn fixture_and_data() -> (Fixture, Arc<Db>) {
    let mut fixture = fixture_with_batch_bytes(cell_shape(), 128 * KIB as usize);
    fixture.config.index.relocation_batch_max_bytes = Some(8 * VALUE);
    let db = open(&fixture);
    for sequence in 0..KEYS {
        write(&db, sequence, sequence);
    }
    for _ in 0..2 {
        for at in 0..130 {
            write(&db, KEYS + at, 7);
        }
    }
    stop_marker(&db);
    flush_durable(&db);
    (fixture, db)
}

fn assert_data(db: &Db, value: impl Fn(u64) -> u64, context: &str) {
    for sequence in 0..KEYS {
        let read = db.get(db.ks("a"), &cell_key(sequence)).expect("read");
        assert_eq!(
            read.as_deref(),
            Some(fill_value(value(sequence)).as_slice()),
            "{context}: key {sequence}"
        );
    }
}

struct Parked {
    resume: SyncSender<()>,
    pass: JoinHandle<bool>,
    cancel: Arc<AtomicBool>,
}

impl Parked {
    /// Lets the pass go on; whether it stored.
    fn resume(self) -> bool {
        self.resume.send(()).expect("resume the pass");
        self.pass.join().expect("pass thread")
    }
}

fn park_pass(db: &Arc<Db>, at: Park) -> Parked {
    let core = db.remote_for_test().write_core();
    let (entered, seen) = sync_channel::<()>(1);
    let (resume, parked): (SyncSender<()>, Receiver<()>) = sync_channel(1);
    match at {
        Park::Copy => {
            let (copied, first) = sync_channel(1);
            core.test_hooks.lock().relocation_copy_pause = Some((copied, parked));
            std::thread::spawn(move || {
                if first.recv().is_ok() {
                    let _ = entered.send(());
                }
            });
        }
        Park::Cell => {
            let parked = parking_lot::Mutex::new(Some((entered, parked)));
            core.table
                .large_table()
                .fp
                .0
                .write()
                .fp_relocation_flush_before_completion =
                crate::failpoints::FailPoint::from_fn(move || {
                    if let Some((entered, parked)) = parked.lock().take() {
                        let _ = entered.send(());
                        let _ = parked.recv_timeout(WAIT);
                    }
                });
        }
    }
    let cancel = Arc::new(AtomicBool::new(false));
    let (pass_db, pass_cancel) = (Arc::clone(db), Arc::clone(&cancel));
    let pass = std::thread::spawn(move || {
        pass_db
            .remote_for_test()
            .relocation_pass(false, &pass_cancel)
            .is_ok_and(|report| report.stored_target.is_some())
    });
    seen.recv_timeout(WAIT).expect("the pass parks");
    Parked {
        resume,
        pass,
        cancel,
    }
}

/// The next pass moves what is left and retires the first file.
fn finish(fixture: &Fixture, db: Arc<Db>, epoch: u64, value: impl Fn(u64) -> u64, context: &str) {
    assert_data(&db, &value, context);
    let report = pass(&db);
    assert!(report.stored_target.is_some(), "{context}: {report:?}");
    assert!(
        !owner_wal_exists(fixture, 0, epoch, 0),
        "{context}: {report:?}"
    );
    assert_data(&db, &value, context);
    db.wait_for_background_threads_to_finish().unwrap();
}

/// A store of the whole index between the copies and the re-points, then a
/// process crash or a power cut of the owner.
#[test]
fn a_crash_mid_copy_after_a_store_loses_no_value() {
    for lost in [None, Some(0)] {
        let (mut fixture, db) = fixture_and_data();
        let epoch = serving_epoch(&db);
        let parked = park_pass(&db, Park::Copy);
        db.remote_for_test()
            .force_rebuild_index()
            .expect("store during the copy");
        let (db, _) = crash(&mut fixture, epoch, lost, move || {
            let _ = parked.resume();
            let _ = db.wait_for_background_threads_to_finish();
        });
        finish(&fixture, db, epoch, |sequence| sequence, "after the crash");
    }
}

/// A refused copy, its re-points in memory, then a crash before any store.
#[test]
fn a_crash_after_a_refused_copy_loses_no_value() {
    let (mut fixture, db) = fixture_and_data();
    let epoch = serving_epoch(&db);
    let parked = park_pass(&db, Park::Copy);
    db.remote_for_test()
        .write_core()
        .room
        .set_limits_for_test(1, u64::MAX / 8, 0);
    assert!(!parked.resume(), "a refused pass");
    let (db, _) = crash(&mut fixture, epoch, None, close(db));
    finish(&fixture, db, epoch, |sequence| sequence, "after the crash");
}

/// A close while the pass copies, and one while it re-points with no time
/// left: the pass ends, retires nothing, and the reopened database finishes.
#[test]
fn a_close_during_a_pass_loses_no_value() {
    for at in [Park::Copy, Park::Cell] {
        let (fixture, db) = fixture_and_data();
        let epoch = serving_epoch(&db);
        let parked = park_pass(&db, at);
        db.remote_for_test()
            .write_core()
            .test_hooks
            .lock()
            .stop_timeout = matches!(at, Park::Cell).then_some(Duration::ZERO);
        // Relaxed: the pass reads it as a hint, as at a shutdown.
        parked.cancel.store(true, Ordering::Relaxed);
        assert!(!parked.resume(), "{at:?}: a cancelled pass");
        assert!(owner_wal_exists(&fixture, 0, epoch, 0), "{at:?}");
        db.remote_for_test()
            .write_core()
            .test_hooks
            .lock()
            .stop_timeout = None;
        close(db)();
        let db = open(&fixture);
        finish(&fixture, db, epoch, |sequence| sequence, "after the reopen");
    }
}

/// A checkpoint taken during the copy reads the values it saw, also after the
/// overwrites that follow it and after the pass.
#[test]
fn a_checkpoint_taken_during_the_copy_keeps_its_values() {
    let (fixture, db) = fixture_and_data();
    let epoch = serving_epoch(&db);
    let parked = park_pass(&db, Park::Copy);
    let checkpoint = db.checkpoint();
    for round in [1000, 2000] {
        for sequence in 0..KEYS {
            write(&db, sequence, round + sequence);
        }
    }
    flush_durable(&db);
    assert!(parked.resume(), "the pass stores");
    assert_eq!(
        db.remote_for_test()
            .write_core()
            .table
            .relocation_counters()
            .unmet_survivors
            .get(),
        0
    );
    let held: std::collections::BTreeMap<Vec<u8>, Vec<u8>> = checkpoint
        .iterator(db.ks("a"))
        .map(|row| {
            let (key, value) = row.expect("checkpoint row");
            (key.to_vec(), value.to_vec())
        })
        .collect();
    for sequence in 0..KEYS {
        assert_eq!(
            held.get(&cell_key(sequence)),
            Some(&fill_value(sequence)),
            "checkpoint of key {sequence}"
        );
    }
    assert!(!owner_wal_exists(&fixture, 0, epoch, 0));
    close(db)();
    let db = open(&fixture);
    assert_data(&db, |sequence| 2000 + sequence, "after the reopen");
    db.wait_for_background_threads_to_finish().unwrap();
}

/// A checkpoint held from the copy on, overwrites, and a crash or a power cut
/// of the owner: with the pass still copying, and after it has stored and
/// retired under the checkpoint.
#[test]
fn a_crash_with_a_checkpoint_held_during_the_copy_loses_no_value() {
    for (lost, passed) in [
        (None, false),
        (Some(0), false),
        (None, true),
        (Some(0), true),
    ] {
        let context = format!("lost {lost:?}, passed {passed}");
        let (mut fixture, db) = fixture_and_data();
        let epoch = serving_epoch(&db);
        let parked = park_pass(&db, Park::Copy);
        let checkpoint = db.checkpoint();
        for sequence in 0..KEYS {
            write(&db, sequence, 1000 + sequence);
        }
        flush_durable(&db);
        let parked = if passed {
            assert!(parked.resume(), "{context}: the pass stores");
            None
        } else {
            Some(parked)
        };
        let (db, _) = crash(&mut fixture, epoch, lost, move || {
            drop(checkpoint);
            if let Some(parked) = parked {
                let _ = parked.resume();
            }
            let _ = db.wait_for_background_threads_to_finish();
        });
        let value = |sequence| 1000 + sequence;
        if passed {
            // The pass left nothing to move.
            assert_data(&db, value, &context);
            pass(&db);
            assert_data(&db, value, &context);
            db.wait_for_background_threads_to_finish().unwrap();
        } else {
            finish(&fixture, db, epoch, value, &context);
        }
    }
}

/// Another coordinator takes the database over, from a copy of the authority's
/// files, while the pass of this one is parked and this one is alive. The stale
/// pass retires nothing, and the new coordinator finishes.
#[test]
fn a_takeover_during_a_pass_loses_no_value() {
    for at in [Park::Copy, Park::Cell] {
        let (fixture, db) = fixture_and_data();
        let epoch = serving_epoch(&db);
        let parked = park_pass(&db, at);
        let image = tempdir::TempDir::new("log-order-takeover").unwrap();
        let authority = image.path().join("authority");
        // With its modes: the open refuses a registry that others can read.
        let copied = std::process::Command::new("cp")
            .arg("-a")
            .arg(fixture.authority())
            .arg(&authority)
            .status()
            .expect("run cp");
        assert!(copied.success(), "copy the authority: {copied}");
        let taken = Db::open_remote_local_fixture(
            &authority,
            fixture.shape.clone(),
            fixture.config.clone(),
        )
        .expect("take over");
        assert!(!parked.resume(), "{at:?}: a fenced pass stores nothing");
        assert!(owner_wal_exists(&fixture, 0, epoch, 0), "{at:?}");
        // Its authority is gone: no shutdown store.
        db.remote_for_test()
            .write_core()
            .test_hooks
            .lock()
            .skip_shutdown_checkpoint = true;
        drop(db);
        finish(
            &fixture,
            taken,
            epoch,
            |sequence| sequence,
            "after the takeover",
        );
    }
}

/// The owner goes away while the pass copies; after it returns, nothing is
/// lost and a pass finishes.
#[test]
fn an_owner_lost_during_the_copy_loses_no_value() {
    let (mut fixture, db) = fixture_and_data();
    let epoch = serving_epoch(&db);
    let parked = park_pass(&db, Park::Copy);
    fixture.stop_owners();
    assert!(!parked.resume(), "a pass without its owner stores nothing");
    db.remote_for_test()
        .write_core()
        .test_hooks
        .lock()
        .skip_shutdown_checkpoint = true;
    drop(db);
    fixture.restart_owners().expect("restart the owner");
    let db = open(&fixture);
    finish(&fixture, db, epoch, |sequence| sequence, "after the owner");
}
