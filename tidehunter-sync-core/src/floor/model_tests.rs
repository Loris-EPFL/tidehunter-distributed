//! Shuttle models of the published floor and its 16-shard eventcount.
//!
//! Every model constructs its state inside the checked closure (shuttle re-runs
//! the closure in one process, so a captured `static` would leak between
//! executions) and asserts an invariant rather than a fixed history.
//!
//! Invariants: a waiter that parks on a target is woken by the crossing that
//! covers it (no lost wakeup), a reported cover was published before the waiter
//! returned, the watermark never decreases, and a failure notification reaches
//! every parked waiter.
//!
//! `shuttle` executes every atomic operation as `SeqCst` (`shuttle-std 0.1.5`),
//! so a weakened `Release`/`Acquire` pair cannot be distinguished from the
//! production ordering. The injected bug is therefore the documented
//! registration race: the notifier reads the waiter count outside the gate, so
//! a waiter can register after that read and park with no notification. The
//! scheduler reaches that window, so the injected model deadlocks.

use super::{FloorWait, PublishedFloor};
use crate::sync::{
    AtomicBool, AtomicU64, AtomicUsize, Condvar, Mutex, MutexGuard, Ordering, PoisonError,
};
use shuttle::sync::Arc;
use shuttle::thread;
use std::time::{Duration, Instant};

/// Join without `unwrap`: shuttle's join error is `Box<dyn Any + Send>`, which
/// is not `Debug`, so `unwrap`/`expect` cannot format it. A panicking model
/// thread still fails the test.
fn join<T>(handle: shuttle::thread::JoinHandle<T>) -> T {
    match handle.join() {
        Ok(value) => value,
        // Re-raise the thread's own panic so its assertion message survives.
        Err(payload) => std::panic::resume_unwind(payload),
    }
}

/// Random iterations that keep the whole model suite inside a few seconds.
const CI_ITERATIONS: usize = 100;
/// Exhaustive bound for the two-thread models; the reachable state is tiny.
const DFS_ITERATIONS: usize = 2_000;
/// Fixed seeds keep a CI run reproducible (TST-6); shuttle prints the schedule
/// of a failing iteration for replay.
const SEED_CROSSING: u64 = 0x5eed_0011;
const SEED_MONOTONIC: u64 = 0x5eed_0012;
const SEED_FAILURE: u64 = 0x5eed_0013;

/// The model is time-free in the ways that matter: a deadline only turns a
/// lost wakeup into a named failure outside shuttle, and shuttle's condition
/// variable wait never times out.
fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(3_600)
}

/// A waiter for a value the publisher crosses: whichever order the two threads
/// take, the waiter must return `Covered`, never time out or hang.
fn crossing_wakes_the_parked_waiter() {
    let floor = Arc::new(PublishedFloor::new(0));
    let waiter = {
        let floor = Arc::clone(&floor);
        thread::spawn(move || floor.wait_until(2, deadline(), || false).0)
    };
    let publisher = {
        let floor = Arc::clone(&floor);
        thread::spawn(move || floor.advance(0, 2))
    };
    join(publisher);
    let outcome = join(waiter);
    assert!(
        matches!(outcome, FloorWait::Covered),
        "the crossing must cover the waiter, got {outcome:?}"
    );
    assert!(floor.covers(2), "the crossing must be visible");
}

/// A waiter returns `Covered` only after the publisher marked the target
/// published and advanced the watermark.
fn a_cover_implies_the_target_was_published() {
    let floor = Arc::new(PublishedFloor::new(0));
    let is_published = Arc::new(AtomicBool::new(false));
    let waiter = {
        let floor = Arc::clone(&floor);
        let is_published = Arc::clone(&is_published);
        thread::spawn(move || {
            loop {
                match floor.wait_until(2, deadline(), || false).0 {
                    FloorWait::Covered => {
                        assert!(
                            is_published.load(Ordering::Acquire),
                            "the waiter returned Covered before the target was published"
                        );
                        return;
                    }
                    FloorWait::Woken => {}
                    FloorWait::TimedOut => {
                        panic!("a wait for a published target must not time out")
                    }
                }
            }
        })
    };
    let publisher = {
        let floor = Arc::clone(&floor);
        let is_published = Arc::clone(&is_published);
        thread::spawn(move || {
            // The publication flag and the watermark store are both Release;
            // the waiter's Acquire load of the flag must observe the store.
            is_published.store(true, Ordering::Release);
            floor.advance(0, 2);
        })
    };
    join(publisher);
    join(waiter);
}

/// A reader samples the watermark while one publisher advances it: the value
/// never moves backwards.
fn watermark_is_monotonic() {
    let floor = Arc::new(PublishedFloor::new(0));
    let reader = {
        let floor = Arc::clone(&floor);
        thread::spawn(move || {
            let mut last = 0;
            for _ in 0..4 {
                let value = floor.value();
                assert!(
                    value >= last,
                    "the watermark moved backwards: {value} after {last}"
                );
                last = value;
                thread::yield_now();
            }
        })
    };
    let publisher = {
        let floor = Arc::clone(&floor);
        thread::spawn(move || {
            for to in 1..=4 {
                floor.advance(to - 1, to);
            }
        })
    };
    join(publisher);
    join(reader);
}

/// A failure notification reaches every parked waiter, including one that
/// registers in the failure window; none waits out its deadline.
fn failure_reaches_every_waiter() {
    let floor = Arc::new(PublishedFloor::new(0));
    let failed = Arc::new(AtomicBool::new(false));
    let mut waiters = Vec::with_capacity(4);
    for index in 0..4u64 {
        let floor = Arc::clone(&floor);
        let failed = Arc::clone(&failed);
        waiters.push(thread::spawn(move || {
            match floor
                .wait_until(index + 1, deadline(), || failed.load(Ordering::Acquire))
                .0
            {
                FloorWait::Covered => panic!("an unpublished target was covered"),
                FloorWait::Woken => assert!(
                    failed.load(Ordering::Acquire),
                    "a wake arrived without a failure or a crossing"
                ),
                FloorWait::TimedOut => panic!("a failed floor must not time out"),
            }
        }));
    }
    let breaker = {
        let floor = Arc::clone(&floor);
        let failed = Arc::clone(&failed);
        thread::spawn(move || {
            // The predicate is published before the notification, as the
            // engine's begin-failure path does.
            failed.store(true, Ordering::Release);
            floor.fail();
        })
    };
    join(breaker);
    for waiter in waiters {
        join(waiter);
    }
}

fn lock_gate(gate: &Mutex<()>) -> MutexGuard<'_, ()> {
    gate.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The injected bug: the notifier reads the waiter count outside the gate and
/// before its watermark store. That is exactly the load the production
/// protocol moved inside the gate: a waiter can pass its under-gate re-check
/// before the store, register after the notifier's count load, and then park
/// with no notification.
struct UnguardedNotify {
    next: AtomicU64,
    waiters: AtomicUsize,
    gate: Mutex<()>,
    changed: Condvar,
}

impl UnguardedNotify {
    fn new(next: u64) -> Self {
        Self {
            next: AtomicU64::new(next),
            waiters: AtomicUsize::new(0),
            gate: Mutex::new(()),
            changed: Condvar::new(),
        }
    }

    /// The production order is store, gate, count. The bug reads the count
    /// first and only takes the gate when it is non-zero.
    fn advance(&self, to: u64) {
        let waiters = self.waiters.load(Ordering::Relaxed);
        self.next.store(to, Ordering::Release);
        if waiters == 0 {
            return;
        }
        let _gate = lock_gate(&self.gate);
        self.changed.notify_all();
    }

    fn wait_until(&self, next: u64) {
        if self.next.load(Ordering::Acquire) >= next {
            return;
        }
        let held = lock_gate(&self.gate);
        if self.next.load(Ordering::Acquire) >= next {
            return;
        }
        self.waiters.fetch_add(1, Ordering::Relaxed);
        let _ = self.changed.wait(held);
        self.waiters.fetch_sub(1, Ordering::Relaxed);
    }
}

fn lost_wakeup_is_reachable() {
    let floor = Arc::new(UnguardedNotify::new(0));
    let waiter = {
        let floor = Arc::clone(&floor);
        thread::spawn(move || floor.wait_until(1))
    };
    let notifier = {
        let floor = Arc::clone(&floor);
        thread::spawn(move || floor.advance(1))
    };
    join(notifier);
    join(waiter);
}

#[test]
fn floor_crossing_never_loses_a_wakeup() {
    shuttle::check_random_with_seed(
        crossing_wakes_the_parked_waiter,
        SEED_CROSSING,
        CI_ITERATIONS,
    );
    shuttle::check_dfs(crossing_wakes_the_parked_waiter, Some(DFS_ITERATIONS));
}

#[test]
fn floor_cover_follows_its_publication() {
    shuttle::check_dfs(
        a_cover_implies_the_target_was_published,
        Some(DFS_ITERATIONS),
    );
}

#[test]
fn floor_watermark_never_decreases() {
    shuttle::check_random_with_seed(watermark_is_monotonic, SEED_MONOTONIC, CI_ITERATIONS);
    shuttle::check_dfs(watermark_is_monotonic, Some(DFS_ITERATIONS));
}

#[test]
fn floor_failure_wakes_every_waiter() {
    shuttle::check_random_with_seed(failure_reaches_every_waiter, SEED_FAILURE, CI_ITERATIONS);
}

/// The injected registration race deadlocks: shuttle reports the parked
/// waiter as a blocked task instead of a cover.
#[test]
#[should_panic(expected = "deadlock!")]
fn floor_unguarded_waiter_count_is_detected() {
    shuttle::check_dfs(lost_wakeup_is_reachable, Some(DFS_ITERATIONS));
}
