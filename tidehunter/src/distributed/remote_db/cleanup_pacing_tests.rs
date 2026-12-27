//! The paced index save of a relocation stripe: chunks, pauses, bounds,
//! cancel and crashes in between.

use super::*;
use crate::distributed::hybrid::pacing::SavePaceTest;
use std::sync::atomic::AtomicUsize;

/// Cells whose values the pass moves; it writes them during the copy.
const MOVED_CELLS: u64 = 4;
/// Cells written above the pass's Stop: the store writes them, in chunks.
const DIRTY_CELLS: u64 = 12;
const PADDING_WRITES: u64 = 200;

fn cell_key(cell: u64, at: u64) -> u64 {
    (cell << 60) | at
}

fn paced_fixture() -> Fixture {
    let mut fixture =
        fixture_with_owners(1, many_cell_shape(), 128 * KIB as usize, 256 * KIB as usize);
    fixture.config.index.paced_cleanup_save = true;
    fixture
}

/// Survivors at the start of the first file, dead padding after them, the
/// pass's Stop, then one write in every other cell. Returns every key's value.
fn lay_out(db: &Arc<Db>) -> Vec<(u64, u8)> {
    let mut values = Vec::new();
    for cell in 0..MOVED_CELLS {
        for at in 0..4 {
            put_on(db, 0, cell_key(cell, at), 0x11);
            values.push((cell_key(cell, at), 0x11));
        }
    }
    for _ in 0..PADDING_WRITES {
        put_on(db, 0, cell_key(0, 100), 0x22);
    }
    values.push((cell_key(0, 100), 0x22));
    stop_marker(db);
    for cell in MOVED_CELLS..MOVED_CELLS + DIRTY_CELLS {
        put_on(db, 0, cell_key(cell, 0), 0x33);
        values.push((cell_key(cell, 0), 0x33));
    }
    flush_durable(db);
    values
}

/// Paces `db` with chunks of `chunk_cells`, writers always busy. Returns the
/// count of pauses started and a receiver that hears of the first one.
fn pace(
    db: &Db,
    chunk_cells: usize,
    pause: Duration,
) -> (Arc<AtomicUsize>, std::sync::mpsc::Receiver<()>) {
    let pauses = Arc::new(AtomicUsize::new(0));
    let (entered, paused) = std::sync::mpsc::sync_channel(1);
    let count = Arc::clone(&pauses);
    *db.remote_for_test().write_core().table.save_pace_test() = Some(SavePaceTest {
        chunk_cells,
        pause,
        busy: true,
        on_pause: Arc::new(move || {
            // Relaxed: the channel orders the count for its reader.
            if count.fetch_add(1, Ordering::Relaxed) == 0 {
                let _ = entered.try_send(());
            }
        }),
    });
    (pauses, paused)
}

type PassOutcome = Result<RelocationReport, LocalDbError>;

/// Runs one pass on a detached thread: a save that does not end its pause
/// fails the test instead of hanging it.
fn spawn_pass(db: &Arc<Db>, cancel: &Arc<AtomicBool>) -> std::sync::mpsc::Receiver<PassOutcome> {
    let (done, outcome) = std::sync::mpsc::sync_channel(1);
    let (db, cancel) = (Arc::clone(db), Arc::clone(cancel));
    std::thread::spawn(move || {
        let result = db.remote_for_test().relocation_pass(false, &cancel);
        // Before the send: the test then takes the database apart.
        drop(db);
        let _ = done.send(result);
    });
    outcome
}

/// The report of a pass that must end within `WAIT`.
fn stored(outcome: std::sync::mpsc::Receiver<PassOutcome>) {
    let report = outcome
        .recv_timeout(WAIT)
        .expect("the save ends its pause")
        .expect("relocation pass");
    assert!(report.stored_target.is_some(), "{report:?}");
}

fn pause_ends(db: &Db, reason: &str) -> u64 {
    db.remote_for_test()
        .write_core()
        .table
        .metrics()
        .relocation_save_pause_ends
        .with_label_values(&[reason])
        .get()
}

fn assert_values(db: &Db, values: &[(u64, u8)]) {
    for &(sequence, byte) in values {
        assert_eq!(
            value_of(db, sequence).as_deref(),
            Some(vec![byte; VALUE].as_slice()),
            "key {sequence:#x}"
        );
    }
}

#[test]
fn a_paced_save_has_at_most_one_chunk_of_flushes_pending() {
    let fixture = paced_fixture();
    let db = open(&fixture);
    let values = lay_out(&db);
    let (pauses, _paused) = pace(&db, 2, Duration::ZERO);
    let core = db.remote_for_test().write_core();
    let gate = Arc::new(parking_lot::Mutex::new(()));
    let held = gate.lock();
    let flushers = Arc::clone(&gate);
    core.table
        .large_table()
        .fp
        .0
        .write()
        .fp_flush_before_completion =
        crate::failpoints::FailPoint::from_fn(move || drop(flushers.lock()));
    std::thread::scope(|scope| {
        let held = held;
        let relocation = scope.spawn(|| pass(&db));
        let started = std::time::Instant::now();
        while core.table.large_table().pending_flushes_for_test() == 0 {
            assert!(started.elapsed() < WAIT, "the store asked for no flush");
            std::thread::yield_now();
        }
        // The store asks for no more while the flushers are held: a store that
        // does not wait for its chunk would have asked for every cell by now.
        std::thread::sleep(Duration::from_millis(200));
        let pending = core.table.large_table().pending_flushes_for_test();
        assert!(pending <= 2, "{pending} flushes pending with chunks of 2");
        drop(held);
        let report = relocation.join().expect("relocation thread");
        assert!(report.stored_target.is_some(), "{report:?}");
    });
    // Relaxed: the pass joined.
    assert!(
        pauses.load(Ordering::Relaxed) >= 3,
        "premise: several chunks"
    );
    assert_values(&db, &values);
    db.wait_for_background_threads_to_finish().unwrap();
}

#[test]
fn a_cancel_in_a_pause_stores_and_retires_nothing() {
    let mut fixture = paced_fixture();
    let db = open(&fixture);
    let values = lay_out(&db);
    let (_, paused) = pace(&db, 1, Duration::from_secs(3600));
    let core = db.remote_for_test().write_core();
    let epoch = serving_epoch(&db);
    let root = core.table.stored_cut();
    let cancel = Arc::new(AtomicBool::new(false));
    let relocation = spawn_pass(&db, &cancel);
    paused.recv_timeout(WAIT).expect("the save pauses");
    cancel.store(true, Ordering::Relaxed);
    db.remote_for_test().wake_relocation_waits();
    let outcome = relocation
        .recv_timeout(WAIT)
        .expect("a cancel ends the pause");
    assert!(outcome.is_err(), "{outcome:?}");
    assert_eq!(core.table.stored_cut(), root, "a cancelled save stored");
    assert!(
        owner_wal_exists(&fixture, 0, epoch, 0),
        "a cancelled save retired a file"
    );
    assert_eq!(pause_ends(&db, "cancel"), 1);
    core.ensure_healthy().expect("a cancel is no failure");
    // The next pass finds the re-points written, stores and retires.
    core.table
        .save_pace_test()
        .as_mut()
        .expect("set above")
        .busy = false;
    stored(spawn_pass(&db, &Arc::default()));
    assert!(
        !owner_wal_exists(&fixture, 0, epoch, 0),
        "the file is never retired"
    );
    let (db, _lost) = crash_losing_unsynced_tail(&mut fixture, epoch, 0, close(db));
    assert_values(&db, &values);
    db.wait_for_background_threads_to_finish().unwrap();
}

/// A checkpoint held across a paced save: the save stores, and the view still
/// reads the value it was taken at, from the copy.
#[test]
fn a_paced_save_under_a_held_checkpoint_stores_and_keeps_its_values() {
    let fixture = paced_fixture();
    let db = open(&fixture);
    let values = lay_out(&db);
    let core = db.remote_for_test().write_core();
    let epoch = serving_epoch(&db);
    let (cut, latch) = core.table.pin_checkpoint();
    let moved = cell_key(1, 1);
    put_on(&db, 0, moved, 0x55);
    flush_durable(&db);
    let (pauses, _paused) = pace(&db, 1, Duration::ZERO);
    stored(spawn_pass(&db, &Arc::default()));
    // Relaxed: the pass ended.
    assert!(pauses.load(Ordering::Relaxed) > 0, "premise: paced");
    assert!(!owner_wal_exists(&fixture, 0, epoch, 0), "premise: retired");
    let ks = db.ks("a");
    let seen = core
        .table
        .get(ks, &key(moved), cut)
        .expect("checkpoint lookup")
        .expect("indexed at the checkpoint");
    let (member, _) = db
        .remote_for_test()
        .value_reader()
        .read_source_record(core.table.shape().ks(ks), &key(moved), seen)
        .expect("read at the checkpoint");
    let (_, value) = member.expect("a put");
    assert_eq!(value.as_ref(), vec![0x11; VALUE], "the checkpoint's value");
    assert_eq!(value_of(&db, moved), Some(vec![0x55; VALUE]));
    drop(latch);
    for &(sequence, byte) in &values {
        let byte = if sequence == moved { 0x55 } else { byte };
        assert_eq!(value_of(&db, sequence), Some(vec![byte; VALUE]));
    }
    db.wait_for_background_threads_to_finish().unwrap();
}

/// Writes to saved and unsaved cells during a pause: nothing is retired before
/// the root is stored, and after a power cut every write and moved value is
/// there.
#[test]
fn writes_between_two_chunks_survive_a_power_cut() {
    let mut fixture = paced_fixture();
    let db = open(&fixture);
    let mut values = lay_out(&db);
    let core = db.remote_for_test().write_core();
    let epoch = serving_epoch(&db);
    let stored = core.table.stored_cut();
    let (entered, paused) = std::sync::mpsc::sync_channel(1);
    let (release, resume) = std::sync::mpsc::sync_channel::<()>(1);
    let resume = parking_lot::Mutex::new(Some(resume));
    *core.table.save_pace_test() = Some(SavePaceTest {
        // Half of the dirty cells are saved at the first pause.
        chunk_cells: DIRTY_CELLS as usize / 2,
        pause: Duration::ZERO,
        busy: true,
        on_pause: Arc::new(move || {
            if let Some(resume) = resume.lock().take() {
                let _ = entered.send(());
                let _ = resume.recv_timeout(WAIT);
            }
        }),
    });
    std::thread::scope(|scope| {
        let release = release;
        let relocation = scope.spawn(|| pass(&db));
        paused.recv_timeout(WAIT).expect("the save pauses");
        assert_eq!(core.table.stored_cut(), stored, "stored before the end");
        assert!(
            owner_wal_exists(&fixture, 0, epoch, 0),
            "a file retired before the root is stored"
        );
        // A new write in every cell and a newer value of one moved key.
        for cell in 0..MOVED_CELLS + DIRTY_CELLS {
            put_on(&db, 0, cell_key(cell, 7), 0x44);
            values.push((cell_key(cell, 7), 0x44));
        }
        put_on(&db, 0, cell_key(1, 1), 0x55);
        for value in &mut values {
            if value.0 == cell_key(1, 1) {
                value.1 = 0x55;
            }
        }
        flush_durable(&db);
        release.send(()).expect("resume the save");
        let report = relocation.join().expect("relocation thread");
        assert!(report.stored_target.is_some(), "{report:?}");
    });
    assert!(!owner_wal_exists(&fixture, 0, epoch, 0), "premise: retired");
    let (db, _lost) = crash_losing_unsynced_tail(&mut fixture, epoch, 0, close(db));
    assert_values(&db, &values);
    db.wait_for_background_threads_to_finish().unwrap();
}

#[test]
fn the_replay_bound_ends_the_pause_and_every_later_one() {
    let mut fixture = paced_fixture();
    // Four intervals: 512 KiB, 64 values.
    fixture.config.index.snapshot_written_bytes = 128 * KIB;
    let db = open(&fixture);
    let values = lay_out(&db);
    let (pauses, paused) = pace(&db, 1, Duration::from_secs(3600));
    let relocation = spawn_pass(&db, &Arc::default());
    paused.recv_timeout(WAIT).expect("the save pauses");
    for _ in 0..65 {
        put_on(&db, 0, cell_key(1, 100), 0x66);
    }
    stored(relocation);
    // Relaxed: the pass ended.
    assert_eq!(pauses.load(Ordering::Relaxed), 1, "paused past the bound");
    assert_eq!(pause_ends(&db, "replay"), 1);
    assert_values(&db, &values);
    db.wait_for_background_threads_to_finish().unwrap();
}

#[test]
fn an_owner_past_half_of_its_files_is_saved_without_a_pause() {
    let fixture = paced_fixture();
    let db = open(&fixture);
    let values = lay_out(&db);
    let (pauses, _paused) = pace(&db, 1, Duration::from_secs(3600));
    let core = db.remote_for_test().write_core();
    // Past half of the file limit, with room for the pass's copies.
    let files = core.clients[0]
        .granted_end
        .load(Ordering::Relaxed)
        .div_ceil(FILE);
    core.room.set_limits_for_test(u64::MAX, 2 * files - 1, 0);
    stored(spawn_pass(&db, &Arc::default()));
    // Relaxed: the pass ended.
    assert_eq!(pauses.load(Ordering::Relaxed), 0, "paused past the bound");
    assert_eq!(pause_ends(&db, "owner_room"), 1);
    assert_values(&db, &values);
    db.wait_for_background_threads_to_finish().unwrap();
}

/// Without busy writers the paced save runs at full speed.
#[test]
fn an_idle_database_is_saved_without_a_pause() {
    let fixture = paced_fixture();
    let db = open(&fixture);
    let values = lay_out(&db);
    let (pauses, _paused) = pace(&db, 1, Duration::from_secs(3600));
    db.remote_for_test()
        .write_core()
        .table
        .save_pace_test()
        .as_mut()
        .expect("set above")
        .busy = false;
    stored(spawn_pass(&db, &Arc::default()));
    // Relaxed: the pass ended.
    assert_eq!(pauses.load(Ordering::Relaxed), 0, "paused while idle");
    assert_values(&db, &values);
    db.wait_for_background_threads_to_finish().unwrap();
}
