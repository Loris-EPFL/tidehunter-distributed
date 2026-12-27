//! A store interval with more batches than an owner's extent queue holds: the
//! stored replay start stays near the cut, and no crash loses an acknowledged
//! value.

use super::*;

/// Batches of one round, several times what the queue holds.
const WRITES: u64 = 2048;
const KEYS: u64 = 512;

fn value_byte(write: u64) -> u8 {
    (write % 251) as u8
}

/// The writes `writes`, each its own batch, one key after another.
fn write_range(db: &Db, writes: std::ops::Range<u64>) {
    for write in writes {
        put_on(db, 0, write % KEYS, value_byte(write));
    }
}

/// The writes `from..from + WRITES`.
fn write_round(db: &Db, from: u64) {
    write_range(db, from..from + WRITES);
}

/// Every key reads the value of its last write below `end`, a whole number of
/// rounds.
fn assert_last_writes(db: &Db, end: u64) {
    for key in 0..KEYS {
        let last = end - KEYS + key;
        assert_eq!(
            value_of(db, key),
            Some(vec![value_byte(last); VALUE]),
            "key {key}"
        );
    }
}

/// One owner whose queue is sized for a few hundred batches, and whose stores
/// flush every dirty cell, so that their cut reaches the head.
fn capped_fixture() -> Fixture {
    let mut fixture = fixture_with_owners(1, shape(), 128 * KIB as usize, 256 * KIB as usize);
    fixture.config.index.snapshot_written_bytes = 1024 * KIB;
    fixture.config.index.snapshot_unload_threshold = 0;
    fixture
}

fn assert_queue_was_full(db: &Db) {
    let hits = db.remote_for_test().pipeline_stats().allocation_cap_hits;
    assert!(hits > 0, "premise: the queue was full");
}

/// Two rounds from `from`, then a store under a checkpoint taken early in the
/// first: its cut is inside a run that later passes over the full queue merged
/// with newer ones, so a run with a wrong start or version loses writes above
/// the cut. Returns the end of the writes.
fn store_below_the_head(db: &Arc<Db>, from: u64) -> u64 {
    let core = db.remote_for_test().write_core();
    // Not a power of two, as run boundaries are: the cut falls inside a run.
    let pinned = from + 299;
    write_range(db, from..pinned);
    let latch = core.table.pin_cut(core.table.last_processed());
    write_range(db, pinned..from + 2 * WRITES);
    let snapshot = core.flush_index().expect("store under the checkpoint");
    assert!(snapshot.stored, "premise: stored: {snapshot:?}");
    drop(latch);
    from + 2 * WRITES
}

/// A crash of the coordinator and a power cut of the owner, then every value
/// below `end` is read back.
fn crash_and_read(fixture: &mut Fixture, db: Arc<Db>, end: u64) -> Arc<Db> {
    let epoch = serving_epoch(&db);
    let (db, _lost) = crash(fixture, epoch, Some(0), move || {
        // A store that failed may have stopped the database.
        let _ = db.wait_for_background_threads_to_finish();
    });
    assert_last_writes(&db, end);
    db
}

/// A relocation pass whose covering store fails after it drained the queue: the
/// database goes on with the region of the store before.
fn fail_a_store_after_its_drain(db: &Arc<Db>) {
    inject_snapshot_fault(SnapshotBoundary::AfterDrain);
    let failed = db
        .remote_for_test()
        .relocation_pass(false, &AtomicBool::new(false));
    assert!(failed.is_err(), "premise: the store failed: {failed:?}");
    db.remote_for_test()
        .write_core()
        .ensure_healthy()
        .expect("premise: the database goes on");
}

#[test]
fn a_store_past_the_extent_cap_starts_replay_near_its_cut() {
    let mut fixture = capped_fixture();
    let db = open(&fixture);
    let epoch = serving_epoch(&db);
    write_round(&db, 0);
    flush_index(&db);
    write_round(&db, WRITES);
    flush_durable(&db);
    assert_queue_was_full(&db);
    let core = db.remote_for_test().write_core();
    // Writes go on while the store runs, so the queue holds extents above its
    // cut when it drains.
    let stop = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let writer = scope.spawn(|| {
            // Relaxed: the join below orders what the writer wrote.
            while !stop.load(Ordering::Relaxed) {
                put_on(&db, 0, KEYS, 1);
            }
        });
        core.flush_index().expect("store");
        stop.store(true, Ordering::Relaxed);
        writer.join().expect("writer");
    });
    flush_durable(&db);
    let end = fixture.nodes[0]
        .log_for_test(epoch)
        .durable_progress()
        .appended_end;
    let behind = end - core.table.stored_fronts()[0].replay_from;
    // A round is 16 MiB of values: a start at the place the queue filled is
    // nearly all of it behind.
    assert!(
        behind < 4 * 1024 * KIB,
        "replay starts {behind} bytes before the end"
    );
    let db = crash_and_read(&mut fixture, db, 2 * WRITES);
    db.wait_for_background_threads_to_finish().unwrap();
}

#[test]
fn a_full_queue_then_a_crash_keeps_every_value() {
    let mut fixture = capped_fixture();
    let db = open(&fixture);
    write_round(&db, 0);
    flush_index(&db);
    let end = store_below_the_head(&db, WRITES);
    flush_durable(&db);
    assert_queue_was_full(&db);
    let db = crash_and_read(&mut fixture, db, end);
    db.wait_for_background_threads_to_finish().unwrap();
}

/// The queue dropped the extents below the failed store's cut: the next crash
/// replays from the region before, and the next store from what is left.
#[test]
fn a_store_that_fails_after_its_drain_loses_nothing() {
    for store_again in [false, true] {
        let mut fixture = capped_fixture();
        let db = open(&fixture);
        write_round(&db, 0);
        flush_index(&db);
        let mut end = store_below_the_head(&db, WRITES);
        // The pass reclaims below this Stop.
        stop_marker(&db);
        flush_durable(&db);
        assert_queue_was_full(&db);
        fail_a_store_after_its_drain(&db);
        if store_again {
            write_round(&db, end);
            end += WRITES;
            flush_index(&db);
        }
        flush_durable(&db);
        let db = crash_and_read(&mut fixture, db, end);
        db.wait_for_background_threads_to_finish().unwrap();
    }
}

/// Keys no later round writes: what a pass copies.
fn write_survivors(db: &Db) {
    for key in KEYS + 1..KEYS + 65 {
        put_on(db, 0, key, 0x77);
    }
}

/// A pass copies and re-points with the queue full, and is stopped before any
/// store: the copies are not synced, and the region still names the originals.
#[test]
fn an_unstored_relocation_with_a_full_queue_loses_nothing() {
    let mut fixture = capped_fixture();
    let db = open(&fixture);
    write_survivors(&db);
    write_round(&db, 0);
    stop_marker(&db);
    flush_index(&db);
    let end = store_below_the_head(&db, WRITES);
    flush_durable(&db);
    assert_queue_was_full(&db);
    let core = db.remote_for_test().write_core();
    let (entered, copying) = std::sync::mpsc::sync_channel(1);
    let (go, resume) = std::sync::mpsc::sync_channel(1);
    core.test_hooks.lock().relocation_copy_pause = Some((entered, resume));
    let cancel = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let go = go;
        let pass = scope.spawn(|| db.remote_for_test().relocation_pass(false, &cancel));
        copying.recv_timeout(WAIT).expect("the pass copies");
        // Relaxed: a hint the pass reads before its next cell.
        cancel.store(true, Ordering::Relaxed);
        go.send(()).expect("resume the pass");
        let ended = pass.join().expect("relocation thread");
        assert!(
            ended.is_err(),
            "premise: stopped before its store: {ended:?}"
        );
    });
    let db = crash_and_read(&mut fixture, db, end);
    for key in KEYS + 1..KEYS + 65 {
        assert_eq!(value_of(&db, key), Some(vec![0x77; VALUE]), "key {key}");
    }
    db.wait_for_background_threads_to_finish().unwrap();
}

/// A new open replays the streams before it from the stored region, and its own
/// from the start: crash before it stores anything, with its queue empty and
/// full.
#[test]
fn a_takeover_then_a_crash_before_its_first_store_loses_nothing() {
    let mut fixture = capped_fixture();
    let db = open(&fixture);
    write_round(&db, 0);
    flush_index(&db);
    let end = store_below_the_head(&db, WRITES);
    flush_durable(&db);
    let taken_over = crash_and_read(&mut fixture, db, end);
    // A process crash: an owner has no stream of an open that wrote nothing.
    let epoch = serving_epoch(&taken_over);
    let (db, _) = crash(&mut fixture, epoch, None, move || {
        taken_over
            .wait_for_background_threads_to_finish()
            .expect("close");
    });
    assert_last_writes(&db, end);
    write_round(&db, end);
    flush_durable(&db);
    assert_queue_was_full(&db);
    let db = crash_and_read(&mut fixture, db, end + WRITES);
    db.wait_for_background_threads_to_finish().unwrap();
}
