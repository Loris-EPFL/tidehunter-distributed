use super::*;
use crate::distributed::remote_db::pipeline_tests::Fixture;
use crate::distributed::remote_db::write_core::sequencer::Resolution;
use crate::distributed::types::{BatchId, BatchVersion};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

/// Waits without a fixed sleep until `predicate` holds, bounded by a failure
/// deadline so a lost wake fails the test instead of wedging the suite.
fn wait_until(what: &str, predicate: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !predicate() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        thread::yield_now();
    }
}

#[test]
fn uncertain_append_fails_every_slot_without_reclaiming_a_generation() {
    let fixture = Fixture::new();
    let database = fixture.open();
    let core = Arc::clone(&database.core);
    let completion = CoreCompletion::new(&core);
    for sequence in 0..2 {
        assert_eq!(
            core.sequencer.allocate(BatchId {
                database: fixture.config.storage.database,
                operation: fixture.operation(0, sequence),
            }),
            sequence
        );
        core.sequencer
            .transition(sequence, Resolution::Allocated, Resolution::Ready)
            .unwrap();
    }
    let causal = BatchVersion {
        epoch: core.epoch,
        sequence: 1,
    };
    completion.failed(
        0,
        &[0, 1],
        LocalDbError::unknown(causal, "injected uncertain owner append"),
    );
    for sequence in 0..2 {
        let version = BatchVersion {
            epoch: core.epoch,
            sequence,
        };
        let error = core.sequencer.wait(version, Instant::now()).unwrap_err();
        assert_eq!(error.uncertain_version, Some(version));
        assert!(error.message().contains("injected uncertain owner append"));
        assert_eq!(
            core.sequencer.resolution(sequence),
            Some(Resolution::Unknown)
        );
        core.release_sequence(sequence).unwrap();
    }
    assert_eq!(core.sequencer.reuse_next(), 0);
    assert_eq!(core.published_next(), 0);
    assert!(core.ensure_healthy().is_err());
    assert!(core.reads.failed());
    assert!(core.first_failure.get().unwrap().contains("sequence: 1"));
    assert!(core.shutdown().is_err());
}

/// A reservation is all-or-nothing: with one slot left, a frame that needs two
/// is refused whole, so no frame is ever sealed with a partial reservation.
#[test]
fn a_publication_budget_is_all_or_nothing_at_its_bound() {
    let budget = PublicationBudget::new(2);
    let first = budget.take(2);
    assert!(first.is_some(), "the empty budget refused its own capacity");
    assert!(
        budget.take(1).is_none(),
        "the budget admitted a frame beyond its capacity"
    );
    drop(first);
    let again = budget.take(2);
    assert!(
        again.is_some(),
        "dropping an unspent permit did not return both slots"
    );
}

/// A slot returned before the waiter arms is observed by its predicate load
/// and never parks: the release-before-wait ordering loses no wakeup.
#[test]
fn a_slot_returned_before_the_wait_is_observed_without_parking() {
    let budget = PublicationBudget::new(1);
    let _permit = budget.take(1).expect("one slot");
    budget.release_slots(1);
    let (done, receiver) = mpsc::sync_channel(1);
    let waiting = Arc::clone(&budget);
    let waiter = thread::spawn(move || {
        waiting.bind_worker_wake(thread::current(), Weak::new());
        waiting.wait_for_available(|| false);
        let _ = done.send(());
    });
    receiver
        .recv_timeout(Duration::from_secs(5))
        .expect("a waiter must observe the returned slot without parking");
    waiter.join().expect("wait thread joins");
}

/// The SeqCst waiter/releaser handshake wakes a parked worker on a slot
/// return; the wait uses no timer and resolves promptly.
#[test]
fn a_parked_waiter_wakes_on_a_slot_return() {
    let budget = PublicationBudget::new(1);
    let _permit = budget.take(1).expect("one slot");
    let (done, receiver) = mpsc::sync_channel(1);
    let waiting = Arc::clone(&budget);
    let waiter = thread::spawn(move || {
        waiting.bind_worker_wake(thread::current(), Weak::new());
        waiting.wait_for_available(|| false);
        let _ = done.send(());
    });
    wait_until("waiter armed", || budget.waiting.load(Ordering::SeqCst));
    budget.release_slots(1);
    receiver
        .recv_timeout(Duration::from_secs(5))
        .expect("the slot return must wake the parked waiter");
    waiter.join().expect("wait thread joins");
}

/// Closing the route (stop/failure/exit) wakes a waiter even when no slot is
/// returned: the closed predicate is part of the same SeqCst handshake.
#[test]
fn a_parked_waiter_wakes_on_the_closed_predicate() {
    let budget = PublicationBudget::new(1);
    let _permit = budget.take(1).expect("one slot");
    let closed = Arc::new(AtomicBool::new(false));
    let (done, receiver) = mpsc::sync_channel(1);
    let waiting = Arc::clone(&budget);
    let wait_closed = Arc::clone(&closed);
    let waiter = thread::spawn(move || {
        waiting.bind_worker_wake(thread::current(), Weak::new());
        waiting.wait_for_available(|| wait_closed.load(Ordering::SeqCst));
        let _ = done.send(());
    });
    wait_until("waiter armed", || budget.waiting.load(Ordering::SeqCst));
    closed.store(true, Ordering::SeqCst);
    budget.notify_waiter();
    receiver
        .recv_timeout(Duration::from_secs(5))
        .expect("the closed predicate wake must release the parked waiter");
    waiter.join().expect("wait thread joins");
}

/// The actor returns a slot when it receives the message; the frame's drop
/// returns only the slots it did not spend. A spent slot that came back would
/// let the inbox overfill behind the permit bound.
#[test]
fn a_permit_returns_only_the_slots_its_frame_did_not_spend() {
    let budget = PublicationBudget::new(3);
    let mut permit = budget.take(2).expect("the budget had room for two slots");
    assert!(permit.consume(), "the first reserved message had no slot");
    drop(permit);
    let rest = budget.take(2);
    assert!(
        rest.is_some(),
        "one spent and one unspent slot must leave two free slots"
    );
    assert!(
        budget.take(1).is_none(),
        "a spent slot was returned to the budget"
    );
}
