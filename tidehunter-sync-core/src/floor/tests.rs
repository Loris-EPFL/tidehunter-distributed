//! The published watermark's park protocol.
//!
//! Every test here is deterministic: the condition is a state another thread
//! sets (a watermark crossing, a notification, a registration count), never an
//! elapsed-time premise. The deadlines are liveness guards that turn a lost
//! wake-up into a named failure instead of a hang.

use super::*;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::thread;
use std::time::{Duration, Instant};

/// Liveness guard: far past any scheduling delay of the condition below.
const WAIT: Duration = Duration::from_secs(30);

fn wait_for(what: &str, condition: impl Fn() -> bool) {
    let deadline = Instant::now() + WAIT;
    while !condition() {
        assert!(Instant::now() < deadline, "{what}");
        thread::yield_now();
    }
}

/// A caller the watermark already covers loads it and returns: no gate, no
/// park, one check.
#[test]
fn a_covered_wait_takes_no_gate() {
    let floor = PublishedFloor::new(7);
    assert_eq!(floor.checks(), 0);
    assert!(
        matches!(
            floor.wait_until(7, Instant::now(), || false).0,
            FloorWait::Covered
        ),
        "a covered wait must report Covered"
    );
    assert_eq!(
        floor.gate_acquisitions(),
        0,
        "a covered wait must not take a shard gate"
    );
    assert_eq!(floor.checks(), 1, "it reads the watermark once");
}

/// A waiter that registered before a crossing is woken by it, and one that
/// arrives after the crossing returns without parking.
#[test]
fn a_crossing_wakes_the_waiter_that_registered_first() {
    let floor = Arc::new(PublishedFloor::new(0));
    let waiter = {
        let floor = Arc::clone(&floor);
        thread::spawn(move || floor.wait_until(3, Instant::now() + WAIT, || false).0)
    };
    wait_for("the waiter parked on its shard", || {
        floor.parked_waiters() == 1
    });
    floor.advance(0, 3);
    let outcome = waiter.join().expect("waiter thread");
    assert!(
        matches!(outcome, FloorWait::Covered),
        "the crossing must cover the waiter, got {}",
        match outcome {
            FloorWait::Covered => "Covered",
            FloorWait::Woken => "Woken",
            FloorWait::TimedOut => "TimedOut",
        }
    );
    assert_eq!(floor.value(), 3);
    assert!(
        matches!(
            floor.wait_until(3, Instant::now(), || false).0,
            FloorWait::Covered
        ),
        "a late waiter finds the value and does not park"
    );
}

/// The race the protocol is built to exclude, driven as an interleaving: a
/// waiter that fails its under-gate re-check registers before it parks, so a
/// notifier that runs its gate section afterwards always sees it. Sixteen
/// waiters cross one value that advances in a loop; every waiter must observe
/// the cover without timing out.
#[test]
fn every_registered_waiter_is_woken_across_many_crossings() {
    const WAITERS: u64 = 16;
    // Miri interprets every test on one thread against the wall clock, so the
    // full count runs close to the waiters' deadline there.
    const TARGET: u64 = if cfg!(miri) { 320 } else { 2_000 };
    let floor = Arc::new(PublishedFloor::new(0));
    let mut waiters = Vec::new();
    for index in 0..WAITERS {
        let floor = Arc::clone(&floor);
        // Each waiter waits for a value at or below TARGET, so the advancing
        // thread crosses every one of them.
        let target = (index + 1) * (TARGET / WAITERS);
        waiters.push(thread::spawn(move || {
            let deadline = Instant::now() + WAIT;
            loop {
                match floor.wait_until(target, deadline, || false).0 {
                    FloorWait::Covered => return Ok(()),
                    FloorWait::Woken => {}
                    FloorWait::TimedOut => {
                        return Err(format!(
                            "waiter {index} timed out at {} waiting for {target}",
                            floor.value()
                        ));
                    }
                }
            }
        }));
    }
    for to in 1..=TARGET {
        floor.advance(to - 1, to);
    }
    for (index, waiter) in waiters.into_iter().enumerate() {
        let result = waiter.join().expect("waiter thread");
        assert!(result.is_ok(), "waiter {index}: {:?}", result.err());
    }
    assert_eq!(floor.value(), TARGET);
}

/// A failure notification reaches a waiter that registered before it and one
/// that registers after it (the under-gate stop predicate), so neither sits out
/// its deadline.
#[test]
fn a_failure_wakes_a_waiter_registered_in_its_window() {
    let floor = Arc::new(PublishedFloor::new(0));
    let failed = Arc::new(AtomicBool::new(false));
    let waiter = {
        let floor = Arc::clone(&floor);
        let failed = Arc::clone(&failed);
        thread::spawn(move || {
            let deadline = Instant::now() + WAIT;
            loop {
                match floor
                    .wait_until(9, deadline, || failed.load(Ordering::Acquire))
                    .0
                {
                    FloorWait::Covered => return "covered",
                    FloorWait::Woken => {
                        if failed.load(Ordering::Acquire) {
                            return "interrupted";
                        }
                    }
                    FloorWait::TimedOut => return "timed out",
                }
            }
        })
    };
    wait_for("the waiter parked on its shard", || {
        floor.parked_waiters() == 1
    });
    // The flag is published before the notification, as `begin_failure` does.
    failed.store(true, Ordering::Release);
    floor.fail();
    assert_eq!(
        waiter.join().expect("waiter thread"),
        "interrupted",
        "a failure must wake the parked waiter, not let it time out"
    );
    // A waiter that arrives after the failure finds the predicate under the gate
    // and returns at once.
    assert!(
        matches!(
            floor
                .wait_until(9, Instant::now() + WAIT, || failed.load(Ordering::Acquire))
                .0,
            FloorWait::Woken
        ),
        "a waiter after the failure is interrupted, not parked"
    );
    assert_eq!(
        floor.parked_waiters(),
        0,
        "no waiter stays registered after the notification"
    );
}

/// A wait with no crossing reports the deadline instead of covering.
#[test]
fn a_wait_without_a_crossing_times_out() {
    let floor = PublishedFloor::new(4);
    assert!(
        matches!(
            floor
                .wait_until(5, Instant::now() + Duration::from_millis(5), || false)
                .0,
            FloorWait::TimedOut
        ),
        "an uncovered wait past its deadline must report TimedOut"
    );
    assert_eq!(floor.value(), 4, "a timeout changes no watermark");
}
