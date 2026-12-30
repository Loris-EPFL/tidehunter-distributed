//! A store that fails after it drained the owner queues stops the database: a
//! later store, under a checkpoint below the drained cut, would start replay
//! above batches its region does not cover, and no open would accept it.

use super::*;

const WRITES: u64 = 512;
const KEYS: u64 = 128;

/// The writes `from..from + WRITES`, one key after another.
fn write_round(db: &Db, from: u64) {
    for write in from..from + WRITES {
        put_on(db, 0, write % KEYS, (write % 251) as u8);
    }
}

/// Every key reads the value of its last write below `end`, a whole number of
/// rounds.
fn assert_last_writes(db: &Db, end: u64) {
    for key in 0..KEYS {
        let last = end - KEYS + key;
        assert_eq!(
            value_of(db, key),
            Some(vec![(last % 251) as u8; VALUE]),
            "key {key}"
        );
    }
}

/// One owner, whose stores flush every dirty cell.
fn store_fixture() -> Fixture {
    let mut fixture = fixture_with_owners(1, shape(), 128 * KIB as usize, 256 * KIB as usize);
    fixture.config.index.snapshot_unload_threshold = 0;
    fixture
}

/// A stored region, then one round a checkpoint can be taken after and one
/// above it. Returns the checkpoint's cut.
fn write_around_a_checkpoint(db: &Arc<Db>) -> BatchVersion {
    let core = db.remote_for_test().write_core();
    write_round(db, 0);
    flush_index(db);
    write_round(db, WRITES);
    let held = core.table.last_processed();
    write_round(db, 2 * WRITES);
    held
}

/// A process crash after `db` closed or failed, then every acknowledged value.
fn reopen_and_read(fixture: &mut Fixture, epoch: u64, close: impl FnOnce()) {
    let (db, _) = crash(fixture, epoch, None, close);
    assert_last_writes(&db, 3 * WRITES);
    db.wait_for_background_threads_to_finish().unwrap();
}

#[test]
fn a_relocation_store_that_fails_after_its_drain_stops_the_database() {
    let mut fixture = store_fixture();
    let db = open(&fixture);
    let epoch = serving_epoch(&db);
    let held = write_around_a_checkpoint(&db);
    // The pass reclaims below this Stop.
    stop_marker(&db);
    flush_durable(&db);
    let core = db.remote_for_test().write_core();
    inject_snapshot_fault(SnapshotBoundary::AfterDrain);
    let failed = db
        .remote_for_test()
        .relocation_pass(false, &AtomicBool::new(false));
    assert!(failed.is_err(), "premise: the store failed: {failed:?}");
    // Before anything else stores or fails: only the failed pass itself can
    // have stopped the database. The key is outside the ones read back, since a
    // refused batch may still be replayed.
    let mut batch = db.write_batch();
    batch.write(db.ks("a"), key(KEYS), fill_value(1));
    let written = batch.commit();
    let latch = core.table.pin_cut(held);
    let next = core.flush_index();
    drop(latch);
    reopen_and_read(&mut fixture, epoch, move || {
        let _ = db.wait_for_background_threads_to_finish();
    });
    assert!(next.is_err(), "a store after the failed one: {next:?}");
    assert!(written.is_err(), "the database took a write: {written:?}");
}

/// A store already waiting for the pass lock passed the health check before the
/// failure: the latch under the lock is what refuses it.
#[test]
fn a_store_waiting_behind_the_failed_one_is_refused() {
    let fixture = store_fixture();
    let db = open(&fixture);
    write_round(&db, 0);
    flush_index(&db);
    write_round(&db, WRITES);
    let core = db.remote_for_test().write_core();
    let (parked, resume) = core.table.pause_next_pass();
    std::thread::scope(|scope| {
        let resume = resume;
        let first = scope.spawn(|| {
            inject_snapshot_fault(SnapshotBoundary::AfterDrain);
            core.snapshot_table()
        });
        parked.recv_timeout(WAIT).expect("the first store parks");
        let (done, second) = std::sync::mpsc::sync_channel(1);
        scope.spawn(move || done.send(core.snapshot_table()));
        assert!(
            second.recv_timeout(Duration::from_millis(500)).is_err(),
            "premise: the second store waits for the first"
        );
        resume.send(()).expect("resume the first store");
        let failed = first.join().expect("first store");
        assert!(failed.is_err(), "premise: the store failed: {failed:?}");
        let refused = second
            .recv_timeout(WAIT)
            .expect("the second store ends")
            .expect_err("a store after the failed one");
        assert!(
            refused.message().contains("reopen the database"),
            "{refused}"
        );
    });
    let _ = db.wait_for_background_threads_to_finish();
}

/// A periodic store fails without stopping anything by itself, and the close
/// stores after it, under a checkpoint.
#[test]
fn a_close_after_a_store_that_failed_after_its_drain_stores_nothing() {
    let mut fixture = store_fixture();
    let db = open(&fixture);
    let epoch = serving_epoch(&db);
    let held = write_around_a_checkpoint(&db);
    flush_durable(&db);
    let latch = {
        let core = db.remote_for_test().write_core();
        inject_snapshot_fault(SnapshotBoundary::AfterDrain);
        let failed = core.snapshot_table();
        assert!(failed.is_err(), "premise: the store failed: {failed:?}");
        core.table.pin_cut(held)
    };
    let closed = db.wait_for_background_threads_to_finish();
    drop(latch);
    reopen_and_read(&mut fixture, epoch, || {});
    assert!(closed.is_err(), "the close reported no failure");
}
