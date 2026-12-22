//! Unit coverage of the group-commit coordination: batching, publish after the
//! flush, bounded hand-off, sticky failure and bounded shutdown.

use super::*;
use crate::sync::{Arc, AtomicBool, AtomicU64, Ordering, TrySendError};
use std::time::{Duration, Instant};

/// Liveness guard: far past any scheduling delay of the condition below.
const WAIT: Duration = Duration::from_secs(10);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Record {
    epoch: u64,
    end: u64,
}

impl CommitItem for Record {
    fn epoch(&self) -> u64 {
        self.epoch
    }
}

fn wait_for(what: &str, condition: impl Fn() -> bool) {
    let deadline = Instant::now() + WAIT;
    while !condition() {
        assert!(Instant::now() < deadline, "{what}");
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// Records queued while the committer is held in its batch delay are flushed
/// by one call, and the last one is the published record.
#[test]
fn one_flush_covers_every_queued_record() {
    let shared = Arc::new(Shared::new());
    shared.disable_spin();
    shared.delay_sync(200_000);
    let flushes = Arc::new(AtomicU64::new(0));
    let counted = Arc::clone(&flushes);
    let mut commit = GroupCommit::start(
        Arc::clone(&shared),
        move |batch: &[Record]| {
            counted.fetch_add(1, Ordering::Relaxed);
            assert!(
                batch.len() <= COMMIT_QUEUE_CAPACITY,
                "a batch of {} exceeds the queue capacity {COMMIT_QUEUE_CAPACITY}",
                batch.len()
            );
            Ok(())
        },
        || {},
    )
    .expect("the committer thread starts");
    for end in 1..=3 {
        commit
            .try_commit(Record { epoch: 7, end })
            .expect("the fresh queue has room");
    }
    wait_for("the batch to publish", || shared.synced(7).is_some());
    assert_eq!(
        shared.synced(7),
        Some(Record { epoch: 7, end: 3 }),
        "the last record of the batch is the published one"
    );
    assert_eq!(shared.syncs(), 1, "three records must share one flush");
    assert_eq!(shared.records(), 3, "every queued record reached a flush");
    commit.shutdown();
    assert_eq!(
        flushes.load(Ordering::Relaxed),
        1,
        "shutdown after the batch must not flush again"
    );
}

/// A flush error is sticky, publishes nothing, and fails shutdown with the same
/// message.
#[test]
fn a_flush_error_acknowledges_nothing() {
    let shared = Arc::new(Shared::new());
    shared.disable_spin();
    let mut commit = GroupCommit::start(
        Arc::clone(&shared),
        |_batch: &[Record]| Err("injected flush failure".to_owned()),
        || {},
    )
    .expect("the committer thread starts");
    commit
        .try_commit(Record { epoch: 1, end: 5 })
        .expect("the fresh queue has room");
    wait_for("the sticky failure", || shared.failure().is_some());
    assert_eq!(
        shared.failure().as_deref(),
        Some("injected flush failure"),
        "the flush error is the reported failure"
    );
    assert_eq!(
        shared.synced(1),
        None,
        "a failed flush must not publish a record"
    );
    assert_eq!(shared.records(), 1, "the failed batch was still received");
    commit.shutdown();
    assert_eq!(
        shared.failure().as_deref(),
        Some("injected flush failure"),
        "the failure stays sticky after shutdown"
    );
}

/// A full queue reports `Full` and returns the record, so the caller can retry
/// it after the committer has drained; no record is lost.
#[test]
fn a_full_queue_returns_the_record_for_a_retry() {
    let shared = Arc::new(Shared::new());
    shared.disable_spin();
    let flushed = Arc::new(AtomicU64::new(0));
    let counted = Arc::clone(&flushed);
    let first = Arc::new(AtomicBool::new(true));
    let gate_first = Arc::clone(&first);
    let (release, release_rx) = std::sync::mpsc::sync_channel::<()>(1);
    let mut commit = GroupCommit::start(
        Arc::clone(&shared),
        move |batch: &[Record]| {
            if gate_first.swap(false, Ordering::AcqRel) {
                let _ = release_rx.recv();
            }
            counted.fetch_add(batch.len() as u64, Ordering::Relaxed);
            Ok(())
        },
        || {},
    )
    .expect("the committer thread starts");
    let target = COMMIT_QUEUE_CAPACITY as u64 + 2;
    let mut accepted = 0u64;
    let mut rejected = None;
    while accepted < target && rejected.is_none() {
        let record = Record {
            epoch: accepted + 1,
            end: accepted + 1,
        };
        match commit.try_commit(record) {
            Ok(()) => accepted += 1,
            Err(TrySendError::Full(_)) => rejected = Some(record),
            Err(TrySendError::Disconnected(_)) => {
                panic!("the committer disconnected while accepting records")
            }
        }
    }
    assert!(
        rejected.is_some(),
        "a queue bounded at {COMMIT_QUEUE_CAPACITY} must report Full before {target} records"
    );
    release.send(()).expect("the first flush is waiting");
    let mut record = rejected.expect("the full queue returned the record");
    let mut retries = 0;
    loop {
        match commit.try_commit(record) {
            Ok(()) => {
                accepted += 1;
                break;
            }
            Err(TrySendError::Full(returned)) => {
                record = returned;
                retries += 1;
                assert!(retries < 1_000, "the committer never drained room");
                std::thread::sleep(Duration::from_millis(1));
            }
            Err(TrySendError::Disconnected(_)) => {
                panic!("the committer disconnected before the retry")
            }
        }
    }
    commit.shutdown();
    assert_eq!(
        flushed.load(Ordering::Relaxed),
        accepted,
        "every accepted record and the retried one reached a flush"
    );
}

/// Shutdown drains and flushes a record still queued, so recovery sees it.
#[test]
fn shutdown_flushes_the_pending_batch() {
    let shared = Arc::new(Shared::new());
    shared.disable_spin();
    shared.delay_sync(20_000);
    let mut commit = GroupCommit::start(Arc::clone(&shared), |_batch: &[Record]| Ok(()), || {})
        .expect("the committer thread starts");
    commit
        .try_commit(Record { epoch: 4, end: 9 })
        .expect("the fresh queue has room");
    commit.shutdown();
    assert_eq!(
        shared.synced(4),
        Some(Record { epoch: 4, end: 9 }),
        "shutdown must flush the pending record before it returns"
    );
}

/// A committer that holds its completion past the bounded wait fails the
/// stream, and teardown stays bounded.
#[test]
fn a_hung_shutdown_times_out_and_fails_the_stream() {
    let shared = Arc::new(Shared::new());
    shared.disable_spin();
    let mut commit = GroupCommit::start(Arc::clone(&shared), |_batch: &[Record]| Ok(()), || {})
        .expect("the committer thread starts");
    shared.hold_shutdown(2_000);
    shared.set_shutdown_wait(20);
    let started = Instant::now();
    commit.shutdown();
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "teardown must stay bounded: {:?}",
        started.elapsed()
    );
    let failure = shared.failure().unwrap_or_default();
    assert!(
        failure.contains("shutdown wait"),
        "the timed-out shutdown must report the stream failed, got {failure:?}"
    );
}

/// The published map is per epoch: a successor install does not move the
/// previous epoch's record.
#[test]
fn published_records_are_keyed_by_epoch() {
    let shared = Arc::new(Shared::new());
    shared.disable_spin();
    let mut commit = GroupCommit::start(Arc::clone(&shared), |_batch: &[Record]| Ok(()), || {})
        .expect("the committer thread starts");
    commit
        .try_commit(Record { epoch: 1, end: 5 })
        .expect("the fresh queue has room");
    wait_for("epoch 1 to publish", || shared.synced(1).is_some());
    commit
        .try_commit(Record { epoch: 2, end: 5 })
        .expect("the queue has room");
    wait_for("epoch 2 to publish", || shared.synced(2).is_some());
    assert_eq!(
        shared.synced(1),
        Some(Record { epoch: 1, end: 5 }),
        "a successor epoch must not overwrite epoch 1"
    );
    assert_eq!(
        shared.synced(2),
        Some(Record { epoch: 2, end: 5 }),
        "the successor record is published under its own epoch"
    );
    commit.shutdown();
}
