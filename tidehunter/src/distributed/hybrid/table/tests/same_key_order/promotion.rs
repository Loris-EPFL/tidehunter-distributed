//! Flat promotion (native `promote_flat_job`) over a hybrid cell, also while
//! the flush frontier falls below what an earlier pass moved.

use super::{Layout, Order, Relocated, seen, small_config, version, wait_for_arrivals};
use crate::distributed::test_bounds::PROGRESS_CAP;
use crate::failpoints::FailPoint;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::time::{Duration, Instant};

/// Four keys of one cell, unloading enabled, every version durable.
fn fixture(name: &str) -> Order {
    let fixture = Order::new(
        name,
        Layout {
            keys: 4,
            mutexes: 1,
            value_cache: 0,
            reduced: false,
            unloaded_iterator: false,
            disable_unload: false,
        },
        small_config(),
    );
    fixture.durable(100);
    fixture
}

/// Whether the cell of the fixture's keys holds writes in its BTree overlay.
fn in_overlay(fixture: &Order) -> bool {
    let table = &fixture.table;
    let cut = table.last_processed();
    table
        .large_table()
        .update_cell_index_with_cleanup(
            table.contexts().ks_context(fixture.ks),
            &fixture.cell(0),
            table.loader(),
            // Under `cfg(test)` any overlay key is over the promote threshold.
            |index, _| Ok((index.should_promote_to_flat(cut), false)),
            |_, _| {},
        )
        .expect("read the cell index")
        .expect("the cell exists")
}

fn run_job(fixture: &Order) {
    fixture
        .table
        .large_table()
        .promote_flat_job(&*fixture.table)
        .expect("promotion job");
}

/// A fail point that parks its caller until the returned sender drops. A parked
/// caller holds the fail point table for reading, so a test sets every fail
/// point before the first caller can park; the deadline turns a mistake into a
/// failure.
fn parking_point() -> (FailPoint, Arc<AtomicUsize>, mpsc::Sender<()>) {
    let (release, parked) = mpsc::channel();
    let parked = parking_lot::Mutex::new(parked);
    let arrivals = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&arrivals);
    let point = FailPoint::from_fn(move || {
        counted.fetch_add(1, Ordering::SeqCst);
        let waited = parked.lock().recv_timeout(PROGRESS_CAP);
        assert_ne!(
            waited,
            Err(RecvTimeoutError::Timeout),
            "the test never released the fail point"
        );
    });
    (point, arrivals, release)
}

/// Parks the next job after it compacted its snapshot and before it writes the
/// result back.
fn park_job(fixture: &Order) -> (Arc<AtomicUsize>, mpsc::Sender<()>) {
    let (point, arrivals, release) = parking_point();
    fixture
        .table
        .large_table()
        .fp
        .0
        .write()
        .fp_promote_flat_before_write_back = point;
    (arrivals, release)
}

#[test]
fn the_flat_promotion_thread_compacts_the_overlay() {
    let fixture = fixture("hybrid-flat-thread");
    fixture
        .table
        .start_flat_promotion()
        .expect("start the thread");
    fixture.put(1, 0);
    fixture.put(2, 1);
    fixture.applied(3);
    assert!(
        in_overlay(&fixture),
        "premise: the writes are in the overlay"
    );
    let deadline = Instant::now() + PROGRESS_CAP;
    while in_overlay(&fixture) {
        assert!(Instant::now() < deadline, "no pass compacted the overlay");
        std::thread::sleep(Duration::from_millis(100));
    }
    assert_eq!(fixture.live(0), Some((1, 0)));
    assert_eq!(fixture.live(1), Some((2, 0)));
}

#[test]
fn an_older_write_after_a_pass_stays_behind_the_newer_one() {
    let fixture = fixture("hybrid-flat-late-write");
    // Version 2 is held: the pass must not move version 3.
    fixture.put(3, 0);
    fixture.applied(2);
    run_job(&fixture);
    assert!(in_overlay(&fixture), "a version above the prefix went flat");
    fixture.put(2, 0);
    assert_eq!(fixture.live(0), Some((3, 0)));
    fixture.applied(4);
    run_job(&fixture);
    assert!(!in_overlay(&fixture));
    assert_eq!(fixture.live(0), Some((3, 0)));
    let (cut, latch) = fixture.table.pin_checkpoint();
    assert_eq!(seen(&fixture.keys[0], fixture.get(0, cut)), Some((3, 0)));
    drop(latch);
}

/// A checkpoint latch holds the passes below its cut; a relocation latch then
/// lowers the frontier below what an earlier pass already moved.
#[test]
fn passes_around_falling_frontiers_keep_every_version_and_checkpoint_read() {
    let mut fixture = fixture("hybrid-flat-latches");
    fixture.put(1, 0);
    fixture.applied(2);
    run_job(&fixture);
    let (first, first_latch) = fixture.table.pin_checkpoint();
    assert_eq!(first, version(2));
    // Key 2 is never rewritten, so a flush below its version must keep it.
    fixture.publish(2, &[(0, false), (2, false)]);
    fixture.applied(3);
    run_job(&fixture);
    assert!(
        in_overlay(&fixture),
        "the pass moved a write past a checkpoint"
    );
    assert_eq!(seen(&fixture.keys[0], fixture.get(0, first)), Some((1, 0)));
    assert_eq!(fixture.live(0), Some((2, 0)));
    drop(first_latch);
    run_job(&fixture);
    assert!(!in_overlay(&fixture));

    let (_view, low) = fixture
        .table
        .relocation_view(fixture.ks, &fixture.cell(0), version(2))
        .expect("relocation view");
    fixture.put(3, 0);
    fixture.put(4, 1);
    fixture.applied(5);
    run_job(&fixture);
    assert!(
        in_overlay(&fixture),
        "the pass moved a write past the low latch"
    );
    let (second, second_latch) = fixture.table.pin_checkpoint();
    assert_eq!(second, version(5));
    // The flush frontier is now below the flat version 2.
    fixture.flush();
    let latest = [(0, (3, 0)), (1, (4, 0)), (2, (2, 1))];
    for (key, found) in latest {
        assert_eq!(fixture.live(key), Some(found), "key {key}");
        assert_eq!(
            seen(&fixture.keys[key], fixture.get(key, second)),
            Some(found),
            "key {key} at the checkpoint"
        );
    }
    drop(low);
    drop(second_latch);
    fixture.flush();
    fixture.reopen();
    for (key, found) in latest {
        assert_eq!(fixture.live(key), Some(found), "key {key} reopened");
    }
}

/// A flush captured below a pass in progress: the pass writes its result back
/// while the flush runs, and the completion keeps what the flush did not write.
#[test]
fn a_flush_captured_below_a_running_pass_keeps_what_the_pass_moved() {
    let mut fixture = fixture("hybrid-flat-low-flush");
    fixture.put(1, 0);
    fixture.put(2, 1);
    fixture.applied(3);
    let (job_point, job_arrivals, job_release) = parking_point();
    let (flush_point, flush_arrivals, flush_release) = parking_point();
    {
        let mut points = fixture.table.large_table().fp.0.write();
        points.fp_promote_flat_before_write_back = job_point;
        points.fp_flush_before_completion = flush_point;
    }
    std::thread::scope(|scope| {
        // Owned here so a failed assertion releases both.
        let (job_release, flush_release) = (job_release, flush_release);
        let job = scope.spawn(|| run_job(&fixture));
        wait_for_arrivals(&job_arrivals, 1);
        // Version 2 of key 1 is above the latch, so the flush leaves it out.
        let (_view, low) = fixture
            .table
            .relocation_view(fixture.ks, &fixture.cell(0), version(2))
            .expect("relocation view");
        let flush = scope.spawn(|| fixture.flush());
        wait_for_arrivals(&flush_arrivals, 1);
        drop(job_release);
        job.join().expect("promotion");
        assert_eq!(
            fixture.table.metrics().promote_flat_arc_miss.get(),
            0,
            "premise: the pass wrote back while the flush ran"
        );
        drop(flush_release);
        flush.join().expect("flush");
        drop(low);
    });
    assert_eq!(fixture.live(0), Some((1, 0)));
    assert_eq!(fixture.live(1), Some((2, 0)));
    fixture.put(3, 0);
    fixture.applied(4);
    fixture.flush();
    fixture.reopen();
    assert_eq!(fixture.live(0), Some((3, 0)));
    assert_eq!(fixture.live(1), Some((2, 0)));
}

#[test]
fn a_re_point_during_a_pass_is_kept() {
    let mut relocated = Relocated::new(false);
    let (arrivals, release) = park_job(&relocated.fixture);
    std::thread::scope(|scope| {
        let release = release;
        let job = scope.spawn(|| run_job(&relocated.fixture));
        wait_for_arrivals(&arrivals, 1);
        relocated.apply(false);
        drop(release);
        job.join().expect("promotion");
    });
    let fixture = &relocated.fixture;
    let moved = relocated.moved().offset();
    assert_eq!(relocated.live_address(), moved);
    assert_eq!(fixture.table.metrics().promote_flat_arc_miss.get(), 1);
    run_job(fixture);
    assert_eq!(relocated.live_address(), moved);
    relocated.fixture.flush();
    relocated.fixture.reopen();
    assert_eq!(relocated.live_address(), moved);
}

#[test]
fn a_range_drop_during_a_pass_is_kept() {
    let mut fixture = fixture("hybrid-flat-drop");
    fixture.put(1, 0);
    fixture.put(2, 1);
    fixture.applied(3);
    let (arrivals, release) = park_job(&fixture);
    std::thread::scope(|scope| {
        let release = release;
        let job = scope.spawn(|| run_job(&fixture));
        wait_for_arrivals(&arrivals, 1);
        let cell = fixture.cell(0);
        fixture
            .table
            .drop_cells(fixture.ks, cell.clone(), cell, version(3))
            .expect("drop the cell");
        drop(release);
        job.join().expect("promotion");
    });
    // A later write to the cell must not bring the dropped keys back.
    fixture.put(4, 2);
    assert_eq!(fixture.live(0), None);
    assert_eq!(fixture.live(1), None);
    fixture.applied(5);
    run_job(&fixture);
    fixture.flush();
    fixture.reopen();
    assert_eq!(fixture.live(0), None);
    assert_eq!(fixture.live(1), None);
    assert_eq!(fixture.live(2), Some((4, 0)));
}
