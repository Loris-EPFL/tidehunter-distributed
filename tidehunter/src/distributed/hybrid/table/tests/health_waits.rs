//! A distributed index wait must end with the recorded background failure:
//! a failed index save leaves a cell's pending-flush marker set forever.

use super::{Fixture, version};
use crate::background_health::BackgroundThread;
use crate::db::DbError;
use crate::distributed::codec::RecordKind;
use crate::distributed::hybrid::table::RelocationApply;
use crate::failpoints::FailPoint;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::time::Duration;

const BOUND: Duration = Duration::from_secs(5);

/// Arms the one-shot signal a waiter emits after finding the pending flush.
/// Returns the receiving end; the failpoint sends once and then passes.
fn waiting_signal(fixture: &Fixture) -> mpsc::Receiver<()> {
    let (notify, waiting) = mpsc::channel();
    let first = AtomicBool::new(false);
    fixture
        .table
        .large_table()
        .fp
        .0
        .write()
        .fp_waiting_for_flush = FailPoint::from_fn(move || {
        if !first.swap(true, Ordering::Relaxed) {
            let _ = notify.send(());
        }
    });
    waiting
}

/// One published put in the fixture's single cell, with its flush left pending.
fn pending_put(name: &str) -> (Fixture, crate::key_shape::KeySpace) {
    let fixture = Fixture::new(name);
    fixture.publish(RecordKind::Put, 1, 2, 1_000);
    fixture.table.advance_applied(version(3));
    let ks = fixture.ks();
    let context = fixture.table.contexts().ks_context(ks);
    let cell = fixture.table.shape().ks(ks).cell_id(&[1; 4]);
    fixture
        .table
        .large_table()
        .set_pending_flush_for_test(context, &cell, true);
    (fixture, ks)
}

#[test]
fn update_cell_index_wait_returns_the_background_error() {
    let (fixture, ks) = pending_put("hybrid-health-update-wait");
    let waiting = waiting_signal(&fixture);
    let table = fixture.table.clone();
    let (result_tx, result_rx) = mpsc::channel();
    let waiter = std::thread::spawn(move || {
        let cell = table.shape().ks(ks).cell_id(&[1; 4]);
        let outcome = table.relocation_apply(ks, &cell, RelocationApply::Repoint(&[]), &[]);
        let _ = result_tx.send(outcome);
    });
    waiting
        .recv_timeout(BOUND)
        .expect("the update must wait for the pending flush");
    fixture
        .table
        .inner
        .health
        .record_error(BackgroundThread::Flusher, &DbError::CrCorrupted);
    let outcome = result_rx
        .recv_timeout(BOUND)
        .expect("the wait must end with the recorded background error");
    waiter.join().expect("the waiter thread must not panic");
    let error = outcome.expect_err("expected a typed background failure");
    assert!(
        error.message().contains("BackgroundFailure"),
        "the failure carries the recorded background cause: {error:?}",
    );
}

#[test]
fn range_drop_wait_returns_the_background_error() {
    let (fixture, ks) = pending_put("hybrid-health-range-drop-wait");
    let waiting = waiting_signal(&fixture);
    let table = fixture.table.clone();
    let (result_tx, result_rx) = mpsc::channel();
    let waiter = std::thread::spawn(move || {
        let cell = table.shape().ks(ks).cell_id(&[1; 4]);
        let outcome = table.drop_cells(ks, cell.clone(), cell, version(3));
        let _ = result_tx.send(outcome);
    });
    waiting
        .recv_timeout(BOUND)
        .expect("the range drop must wait for the pending flush");
    fixture
        .table
        .inner
        .health
        .record_error(BackgroundThread::Flusher, &DbError::CrCorrupted);
    let outcome = result_rx
        .recv_timeout(BOUND)
        .expect("the wait must end with the recorded background error");
    waiter.join().expect("the waiter thread must not panic");
    let error = outcome.expect_err("expected a typed background failure");
    assert!(
        error.message().contains("BackgroundFailure"),
        "the failure carries the recorded background cause: {error:?}",
    );
}
