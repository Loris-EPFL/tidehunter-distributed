//! A distributed index wait must end with the recorded background failure:
//! a failed index save leaves a cell's pending-flush marker set forever.

use super::{Fixture, version};
use crate::distributed::codec::RecordKind;
use crate::distributed::hybrid::config::HybridIndexConfig;
use crate::distributed::hybrid::table::RelocationApply;
use crate::failpoints::FailPoint;
use crate::key_shape::KeySpace;
use crate::wal::WalFailPointsInner;
use parking_lot::Mutex;
use std::sync::Arc;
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

/// A cell whose index save is running on a flusher thread. Sending on the
/// returned channel makes that save fail: the flusher panics in the index WAL
/// write, so the pending-flush marker is never cleared.
fn saving_cell(name: &str) -> (Fixture, KeySpace, mpsc::Sender<()>) {
    let fixture = Fixture::with_config(
        name,
        HybridIndexConfig {
            max_dirty_keys: 1,
            ..HybridIndexConfig::for_tests()
        },
    );
    let (entered_tx, entered) = mpsc::channel();
    let (fail, fail_rx) = mpsc::channel();
    let fail_rx = Mutex::new(fail_rx);
    fixture
        .table
        .loader()
        .index_writer()
        .fp
        .0
        .store(Arc::new(WalFailPointsInner {
            fp_multi_write_before_write_buf: FailPoint::from_fn(move || {
                let _ = entered_tx.send(());
                let _ = fail_rx.lock().recv_timeout(BOUND);
                panic!("injected index save failure");
            }),
            ..Default::default()
        }));
    // The second key puts the cell over `max_dirty_keys` and queues the save.
    fixture.publish(RecordKind::Put, 1, 1, 1_000);
    fixture.table.advance_applied(version(2));
    fixture.publish(RecordKind::Put, 2, 2, 2_000);
    entered
        .recv_timeout(BOUND)
        .expect("the flusher must start the index save");
    let ks = fixture.ks();
    (fixture, ks, fail)
}

#[test]
fn update_cell_index_wait_returns_the_background_error() {
    let (fixture, ks, fail) = saving_cell("hybrid-health-update-wait");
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
    fail.send(()).expect("the save is still running");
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
    let (fixture, ks, fail) = saving_cell("hybrid-health-range-drop-wait");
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
    fail.send(()).expect("the save is still running");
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
