//! Shuttle models of the group-commit coordination.
//!
//! Every model constructs its state inside the checked closure and asserts a
//! protocol invariant rather than a fixed history.
//!
//! Invariants: a record is published only after the flush that covers it
//! returned, a flush failure is sticky and visible to every observer, and a
//! full bounded queue returns the record for a retry instead of losing it.
//!
//! `shuttle` executes every atomic operation as `SeqCst`, so the models check
//! the publish *order*, not the `Release`/`Acquire` pairing. The injected bug
//! publishes the record before the flush completes; the scheduler reaches that
//! window and the model's assertion fails as designed.
//!
//! The models never spin on a shared word: an unbounded spin is one infinite
//! branch of the `check_dfs` tree, so the model blocks on a channel instead.

// Test-only code: a failed spawn, send or receive is a test failure.
#![allow(clippy::expect_used)]

use super::{CommitItem, GroupCommit, Shared};
use crate::sync::{AtomicBool, AtomicU64, Ordering};
use shuttle::sync::Arc;
use shuttle::thread;

impl CommitItem for u64 {
    fn epoch(&self) -> u64 {
        *self
    }
}

/// Join without `unwrap`: shuttle's join error is `Box<dyn Any + Send>`, which
/// is not `Debug`, so `unwrap`/`expect` cannot format it.
fn join<T>(handle: shuttle::thread::JoinHandle<T>) -> T {
    match handle.join() {
        Ok(value) => value,
        Err(payload) => std::panic::resume_unwind(payload),
    }
}

const CI_ITERATIONS: usize = 50;
const DFS_ITERATIONS: usize = 2_000;
const SEED_ACK: u64 = 0x5eed_0021;
const SEED_FAILURE: u64 = 0x5eed_0022;
const SEED_BACKPRESSURE: u64 = 0x5eed_0023;

/// The committer holds its one flush until the model releases it: the record
/// must not be visible before then, and must be visible after.
fn ack_waits_for_the_flush() {
    let shared = Arc::new(Shared::new());
    shared.disable_spin();
    let (flushing, flushing_rx) = shuttle::sync::mpsc::sync_channel::<()>(1);
    let (release, release_rx) = shuttle::sync::mpsc::sync_channel::<()>(1);
    let (notified, notified_rx) = shuttle::sync::mpsc::sync_channel::<()>(1);
    let mut commit = GroupCommit::start(
        Arc::clone(&shared),
        move |_batch: &[u64]| {
            flushing.send(()).expect("the model observes the flush");
            let _ = release_rx.recv();
            Ok(())
        },
        move || {
            // Runs on the committer after the publish; a full channel keeps the
            // first token, which is the one the model waits for.
            let _ = notified.try_send(());
        },
    )
    .expect("the committer thread starts");
    commit.try_commit(7).expect("the fresh queue has room");
    // The flush has started and is held: the record must not be visible.
    flushing_rx.recv().expect("the committer reached its flush");
    assert_eq!(
        shared.synced(7),
        None,
        "the record was acknowledged while its flush was still running"
    );
    release
        .send(())
        .expect("the flush is waiting for the release");
    // The notification runs after the publish; the record must be visible.
    notified_rx
        .recv()
        .expect("the committer published its batch");
    assert_eq!(
        shared.synced(7),
        Some(7),
        "the completed flush must publish its record"
    );
    commit.shutdown();
}

/// A flush failure reaches every observer of the shared state and publishes
/// nothing. The observers poll a bounded number of times: shuttle does not
/// model time, so an unbounded poll would be an infinite `check_random` branch.
fn failure_reaches_every_observer() {
    let shared = Arc::new(Shared::new());
    shared.disable_spin();
    let mut commit = GroupCommit::start(
        Arc::clone(&shared),
        |_batch: &[u64]| Err("injected flush failure".to_owned()),
        || {},
    )
    .expect("the committer thread starts");
    let mut observers = Vec::with_capacity(3);
    for _ in 0..3 {
        let shared = Arc::clone(&shared);
        observers.push(thread::spawn(move || {
            for _ in 0..1_000 {
                if let Some(message) = shared.failure() {
                    assert_eq!(
                        message, "injected flush failure",
                        "the observer read a different failure"
                    );
                    return;
                }
                thread::yield_now();
            }
            panic!("the sticky failure never reached an observer");
        }));
    }
    commit.try_commit(1).expect("the fresh queue has room");
    for observer in observers {
        join(observer);
    }
    assert_eq!(
        shared.synced(1),
        None,
        "a failed flush must not publish the record"
    );
    commit.shutdown();
}

/// A bounded queue that reports `Full` returns the record; after the drain the
/// queue accepts the retry and every record reaches exactly one flush.
fn a_full_queue_returns_the_record() {
    let shared = Arc::new(Shared::new());
    shared.disable_spin();
    let flushed = Arc::new(AtomicU64::new(0));
    let counted = Arc::clone(&flushed);
    let calls = Arc::new(AtomicU64::new(0));
    let flush_calls = Arc::clone(&calls);
    let (release, release_rx) = shuttle::sync::mpsc::sync_channel::<()>(1);
    let (drained, drained_rx) = shuttle::sync::mpsc::sync_channel::<()>(1);
    let (drained_again, drained_again_rx) = shuttle::sync::mpsc::sync_channel::<()>(1);
    let mut commit = GroupCommit::start(
        Arc::clone(&shared),
        move |batch: &[u64]| {
            match flush_calls.fetch_add(1, Ordering::Relaxed) {
                // The batch was drained before this call, so the queue has
                // room; the model blocks here until the flush is free.
                0 => {
                    drained.send(()).expect("the model observes the drain");
                    let _ = release_rx.recv();
                }
                // The held flush drained the second batch before it was
                // called, so the bounded queue is empty again.
                1 => drained_again
                    .send(())
                    .expect("the model observes the drain"),
                _ => {}
            }
            counted.fetch_add(batch.len() as u64, Ordering::Relaxed);
            Ok(())
        },
        || {},
    )
    .expect("the committer thread starts");
    let capacity = super::COMMIT_QUEUE_CAPACITY as u64;
    // The first record is held inside the committer's batch until the flush is
    // released, so the channel is empty when the model sees the drain.
    commit.try_commit(0).expect("the fresh queue has room");
    let mut accepted = 1u64;
    drained_rx
        .recv()
        .expect("the committer drained its first batch");
    for record in 1..=capacity {
        commit
            .try_commit(record)
            .expect("the drained channel has room");
        accepted += 1;
    }
    let record = match commit.try_commit(capacity + 1) {
        Ok(()) => panic!("a queue bounded at {capacity} must report Full"),
        Err(shuttle::sync::mpsc::TrySendError::Full(record)) => record,
        Err(shuttle::sync::mpsc::TrySendError::Disconnected(_)) => {
            panic!("the committer disconnected while accepting records")
        }
    };
    release.send(()).expect("the first flush is waiting");
    // The committer drained the second batch: one slot is free again.
    drained_again_rx
        .recv()
        .expect("the committer drained its second batch");
    commit
        .try_commit(record)
        .expect("the drained queue accepts the retried record");
    accepted += 1;
    commit.shutdown();
    assert_eq!(
        flushed.load(Ordering::Relaxed),
        accepted,
        "every accepted record and the retried one reached a flush"
    );
}

/// The production order: flush, then publish.
fn flush_then_ack() {
    early_ack_model(false);
}

/// The injected bug: publish, then flush.
fn ack_then_flush() {
    early_ack_model(true);
}

fn early_ack_model(ack_before_flush: bool) {
    let shared = Arc::new(Shared::new());
    let flushed = Arc::new(AtomicBool::new(false));
    let ack_shared = Arc::clone(&shared);
    let flush_shared = Arc::clone(&shared);
    let flush_flag = Arc::clone(&flushed);
    let (ack, ack_rx) = shuttle::sync::mpsc::sync_channel::<()>(1);
    let committer = thread::spawn(move || {
        if ack_before_flush {
            ack_shared.publish(3);
            // Tell the observer the moment the record is visible.
            ack.send(()).expect("the model observes the publish");
            flush_flag.store(true, Ordering::Release);
        } else {
            flush_flag.store(true, Ordering::Release);
            flush_shared.publish(3);
            ack.send(()).expect("the model observes the publish");
        }
    });
    ack_rx.recv().expect("the committer published the record");
    assert!(
        flushed.load(Ordering::Acquire),
        "acknowledged before the flush covered the record"
    );
    join(committer);
}

#[test]
fn committer_ack_follows_its_flush() {
    shuttle::check_random_with_seed(ack_waits_for_the_flush, SEED_ACK, CI_ITERATIONS);
    shuttle::check_dfs(ack_waits_for_the_flush, Some(DFS_ITERATIONS));
}

#[test]
fn committer_failure_reaches_every_waiter() {
    shuttle::check_random_with_seed(failure_reaches_every_observer, SEED_FAILURE, CI_ITERATIONS);
}

#[test]
fn committer_full_queue_keeps_the_record() {
    shuttle::check_random_with_seed(a_full_queue_returns_the_record, SEED_BACKPRESSURE, 20);
}

#[test]
fn committer_flush_then_ack_is_visible() {
    shuttle::check_dfs(flush_then_ack, Some(DFS_ITERATIONS));
}

/// The injected publish-before-flush model fails as designed: the scheduler
/// reaches the window between the publish and the flush completion.
#[test]
#[should_panic(expected = "acknowledged before the flush covered the record")]
fn committer_early_ack_is_detected() {
    shuttle::check_dfs(ack_then_flush, Some(DFS_ITERATIONS));
}
