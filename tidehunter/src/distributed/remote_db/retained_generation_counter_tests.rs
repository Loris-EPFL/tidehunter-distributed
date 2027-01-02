//! The retained-generation rows of the stored region: which an open loads,
//! skips or misses, and the two counters that stay at zero on the ordinary path.
//!
//! Kept apart from `retained_generation_tests` so that module stays under the
//! file-length cap; it shares that module's fixture and helpers.

use super::retained_generation_tests::{
    EXTRA, WRITES, epoch, fill, fixture_eager, open, open_report, partition, read_back,
    retire_generation_one, row, store, write_range,
};
use crate::distributed::db::Db;
use crate::distributed::hybrid::{SnapshotBoundary, inject_snapshot_fault};
use std::sync::atomic::Ordering;

/// Rows found missing at retirement, and older rows written without a known end.
fn counters(db: &Db) -> (u64, u64) {
    let core = db.remote_for_test().write_core();
    (
        core.retirement_missing_rows.load(Ordering::Acquire),
        core.table.older_rows_without_end(),
    )
}

/// After a store that names generation 1, the next open finds its row in the
/// loaded region, and every retained stream had a known end when its row was
/// built: both counters are zero.
///
/// Negative control (mutation run): `older_streams()` returns nothing (no
/// carry). The region of generation 2 then lacks the row of generation 1.
#[test]
fn the_ordinary_retained_generation_path_leaves_every_alarm_counter_at_zero() {
    let fixture = fixture_eager();
    let db = open(&fixture);
    let first = epoch(&db);
    fill(&db);
    db.wait_for_background_threads_to_finish().unwrap();

    let db = open(&fixture);
    write_range(&db, WRITES..WRITES + EXTRA);
    let core = db.remote_for_test().write_core();
    core.flush_durable().expect("certify");
    core.flush_index().expect("region store");
    eprintln!("generation 2 after its store: counters {:?}", counters(&db));
    assert_eq!(counters(&db).1, 0, "every retained stream had a known end");
    db.wait_for_background_threads_to_finish().unwrap();

    let db = open(&fixture);
    let (opened, _, _) = open_report(&db, "open 3");
    assert!(
        opened.iter().any(|(_, generation, _)| *generation == first),
        "the loaded region names generation {first}: {opened:?}"
    );
    assert_eq!(counters(&db), (0, 0), "(missing rows, rows without end)");
    read_back(&db, "open 3", 0..WRITES + EXTRA);
    db.wait_for_background_threads_to_finish().unwrap();
}

/// The open that trims generation 1 replays it first (trim is the last step of
/// an open) and loads a region that still names it. The open after it, which no
/// store separated from the trim, loads that same region while the manifest no
/// longer retains generation 1: the stale row is skipped.
///
/// Negative control (mutation run): stop skipping the stale row at open (the
/// loader keeps it): the open fails on the unknown generation.
#[test]
fn the_stale_row_of_a_trimmed_generation_is_skipped() {
    let (fixture, first, _second) = retire_generation_one();
    let db = open(&fixture);
    let (opened, _, _) = open_report(&db, "open 3");
    assert!(
        opened.iter().any(|(_, generation, _)| *generation == first),
        "premise: the loaded region names generation {first}: {opened:?}"
    );
    read_back(&db, "open 3", 0..WRITES + EXTRA);
    // A clean close stores a region that no longer names generation 1. A
    // fail-stop stores none, so the region on disk is the one the trim left.
    db.remote_for_test()
        .write_core()
        .begin_failure(&super::LocalDbError::new(
            "injected fail-stop before reopen",
        ));
    drop(db);
    let db = open(&fixture);
    let (opened, _, _) = open_report(&db, "open 4");
    assert!(
        opened.iter().any(|(_, generation, _)| *generation == first),
        "premise: the region loaded at open 4 still names trimmed generation {first}: {opened:?}"
    );
    read_back(&db, "open 4", 0..WRITES + EXTRA);
    db.wait_for_background_threads_to_finish().unwrap();
}

/// A retained generation that never stored a region has no row: the open
/// replays it from zero. Generation 1 fills and its only store crashes before
/// it writes the region (a clean close would store one).
#[test]
fn a_retained_generation_without_a_stored_row_is_replayed_from_zero() {
    let fixture = fixture_eager();
    let db = open(&fixture);
    let first = epoch(&db);
    fill(&db);
    let core = db.remote_for_test().write_core();
    inject_snapshot_fault(SnapshotBoundary::AfterFlush);
    core.flush_index()
        .expect_err("the only store of generation 1 crashes");
    drop(db);

    let db = open(&fixture);
    let (opened, tail_batches, tail_bytes) = open_report(&db, "open 2");
    assert!(
        opened.iter().all(|(_, generation, _)| *generation != first),
        "premise: no region names generation {first}: {opened:?}"
    );
    assert_eq!(counters(&db), (0, 0), "(missing rows, rows without end)");
    assert!(
        tail_batches >= WRITES,
        "replayed from zero: every batch of the stream ({tail_batches} of {WRITES}, {tail_bytes} bytes)"
    );
    read_back(&db, "open 2", 0..WRITES);
    db.wait_for_background_threads_to_finish().unwrap();
}

/// A retained stream whose owner end the coordinator does not know is carried
/// at its previous row, counted, and never dropped from the region.
///
/// Negative control (mutation run): drop the `record_older_row_without_end`
/// call in `region_rows`; the counter stays 0.
#[test]
fn an_older_row_without_a_known_end_is_carried_counted_and_never_dropped() {
    let fixture = fixture_eager();
    let db = open(&fixture);
    let first = epoch(&db);
    fill(&db);
    db.wait_for_background_threads_to_finish().unwrap();

    let db = open(&fixture);
    let (opened, _, _) = open_report(&db, "open 2");
    let carried = row(&opened, first);
    assert!(
        carried.is_some(),
        "premise: generation {first} has a stored row: {opened:?}"
    );
    let core = db.remote_for_test().write_core();
    let key = (partition(&db), first);
    let removed = core
        .with_publisher(move |state| state.positions.remove(&key))
        .unwrap();
    assert!(
        removed.is_some(),
        "premise: the coordinator held a position for {first}"
    );
    write_range(&db, WRITES..WRITES + EXTRA);
    let rows = store(&db, "store without the end of generation 1", &[]);
    assert_eq!(
        row(&rows, first),
        carried,
        "carried, never advanced and never dropped: {rows:?}"
    );
    assert_eq!(
        counters(&db).1,
        1,
        "one older row was written without a known end"
    );
    db.wait_for_background_threads_to_finish().unwrap();
}
