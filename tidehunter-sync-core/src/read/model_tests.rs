//! Shuttle models of the retirement handshake and ring checkout protocol.
//!
//! Every model constructs its state inside the checked closure. Shuttle runs
//! every atomic as `SeqCst`, so these models check the protocol's interleavings,
//! not weakened load/store pairs. The injected bug model omits the retirement
//! check on release and must fail under `check_dfs`.

use super::{Acquire, Checkout, Release, Retire, RetireGate, RingPool};
use crate::sync::{AtomicBool, AtomicUsize, Ordering};
use shuttle::sync::Arc;
use shuttle::thread;
use std::time::{Duration, Instant};

const DFS_ITERATIONS: usize = 2_000;
const CI_ITERATIONS: usize = 100;
const SEED_RETIRE: u64 = 0x5eed_1011;
const SEED_POOL: u64 = 0x5eed_1012;
const SEED_STORM: u64 = 0x5eed_1013;

fn join<T>(handle: shuttle::thread::JoinHandle<T>) -> T {
    match handle.join() {
        Ok(value) => value,
        Err(payload) => std::panic::resume_unwind(payload),
    }
}

fn long_deadline() -> Instant {
    Instant::now() + Duration::from_secs(3_600)
}

/// One reader and the retirer race. A retirer that observed an active count,
/// entered or about to back off, must be noticed by the release that drops the
/// last reference.
fn retirement_handshake_is_total() {
    let gate = Arc::new(RetireGate::new());
    let reader = {
        let gate = Arc::clone(&gate);
        thread::spawn(move || {
            let acquired = gate.try_enter();
            let released = (acquired == Acquire::Entered).then(|| gate.release());
            (acquired, released)
        })
    };
    let retirer = {
        let gate = Arc::clone(&gate);
        thread::spawn(move || gate.begin_retire())
    };
    let (acquired, released) = join(reader);
    let retire = join(retirer);
    match retire {
        // A release that raced the retirer may also see the retirement and
        // notify: the owner then finds nothing left to do.
        Retire::Retired => {
            assert!(
                released != Some(Release::Underflow),
                "a retired gate released an unheld reference"
            );
        }
        // The last release is the reader's own, or the back-off's inside
        // `try_enter`.
        Retire::Deferred => {
            assert!(
                acquired == (Acquire::Retiring { notify: true })
                    || released == Some(Release::Released { notify: true }),
                "the last release missed the retirement notice: {acquired:?}, {released:?}"
            );
        }
    }
}

/// One reader takes the gate, the retirer starts retirement, and the reader
/// backs off or completes. Its single release must publish the notice.
fn back_off_and_completion_use_the_same_release() {
    let gate = Arc::new(RetireGate::new());
    let entered = Arc::new(AtomicBool::new(false));
    let reader = {
        let gate = Arc::clone(&gate);
        let entered = Arc::clone(&entered);
        thread::spawn(move || {
            let first = gate.try_enter();
            if first == Acquire::Entered {
                entered.store(true, Ordering::SeqCst);
            }
            // If retirement began before this second try, this is the back-off
            // path. Both paths return through `release`.
            let second = gate.try_enter();
            let mut notices = 0u64;
            // A back-off released its reference inside `try_enter`.
            for acquired in [first, second] {
                if acquired == (Acquire::Retiring { notify: true }) {
                    notices += 1;
                }
            }
            if first == Acquire::Entered
                && matches!(gate.release(), Release::Released { notify: true })
            {
                notices += 1;
            }
            if second == Acquire::Entered
                && matches!(gate.release(), Release::Released { notify: true })
            {
                notices += 1;
            }
            notices
        })
    };
    let retirer = {
        let gate = Arc::clone(&gate);
        thread::spawn(move || gate.begin_retire())
    };
    let notices = join(reader);
    let retire = join(retirer);
    if retire == Retire::Deferred {
        assert!(
            notices >= 1,
            "a deferred retirement was never completed by a release"
        );
    }
}

/// Injected bug: release reads `retiring` before it decrements. The model
/// detects a deferred retirement with no completion notice.
fn buggy_release_without_retiring_check_is_detected() {
    let active = Arc::new(AtomicUsize::new(0));
    let retiring = Arc::new(AtomicBool::new(false));
    let reader = {
        let active = Arc::clone(&active);
        let retiring = Arc::clone(&retiring);
        thread::spawn(move || {
            active.fetch_add(1, Ordering::SeqCst);
            // Buggy order: the flag is read before the decrement.
            let seen = retiring.load(Ordering::SeqCst);
            active.fetch_sub(1, Ordering::SeqCst) == 1 && seen
        })
    };
    let retirer = {
        let retiring = Arc::clone(&retiring);
        let active = Arc::clone(&active);
        thread::spawn(move || {
            retiring.store(true, Ordering::SeqCst);
            active.load(Ordering::SeqCst) != 0
        })
    };
    let noticed = join(reader);
    let deferred = join(retirer);
    assert!(
        !deferred || noticed,
        "buggy release did not notice a deferred retirement"
    );
}

/// Two threads repeatedly check out and release one pool slot. Both complete
/// and never hold the slot together.
fn two_threads_share_one_slot_without_losing_a_wakeup() {
    let pool = Arc::new(RingPool::new(1));
    let holders = Arc::new(AtomicUsize::new(0));
    let done = Arc::new(AtomicUsize::new(0));
    let mut threads = Vec::new();
    for _ in 0..2 {
        let pool = Arc::clone(&pool);
        let holders = Arc::clone(&holders);
        let done = Arc::clone(&done);
        threads.push(thread::spawn(move || {
            for _ in 0..2 {
                let Checkout::Ring(slot) = pool.checkout_until(0, long_deadline(), || false) else {
                    panic!("pool closed while a caller waited");
                };
                let now = holders.fetch_add(1, Ordering::SeqCst) + 1;
                assert!(now <= 1, "two callers held the only slot");
                holders.fetch_sub(1, Ordering::SeqCst);
                pool.release(slot);
            }
            done.fetch_add(1, Ordering::SeqCst);
        }));
    }
    for handle in threads {
        join(handle);
    }
    assert_eq!(done.load(Ordering::SeqCst), 2);
}

/// A storm of checkers and releasers on two slots keeps the occupancy bound
/// and returns every slot.
fn slot_storm_keeps_the_bound() {
    let pool = Arc::new(RingPool::new(2));
    let holders = Arc::new(AtomicUsize::new(0));
    let threads: Vec<_> = (0..3)
        .map(|_| {
            let pool = Arc::clone(&pool);
            let holders = Arc::clone(&holders);
            thread::spawn(move || {
                for _ in 0..2 {
                    let Checkout::Ring(slot) = pool.checkout_until(0, long_deadline(), || false)
                    else {
                        panic!("pool closed");
                    };
                    assert!(holders.fetch_add(1, Ordering::SeqCst) < 2, "over-admitted");
                    holders.fetch_sub(1, Ordering::SeqCst);
                    pool.release(slot);
                }
            })
        })
        .collect();
    for handle in threads {
        join(handle);
    }
    let (a, b) = (pool.try_checkout(0), pool.try_checkout(1));
    assert!(a.is_some() && b.is_some(), "all slots returned");
}

#[test]
fn retirement_handshake_is_total_under_shuttle() {
    shuttle::check_dfs(retirement_handshake_is_total, Some(DFS_ITERATIONS));
}

#[test]
fn back_off_and_completion_use_the_same_release_under_shuttle() {
    shuttle::check_random_with_seed(
        back_off_and_completion_use_the_same_release,
        SEED_RETIRE,
        CI_ITERATIONS,
    );
}

#[test]
fn buggy_release_without_retiring_check_is_detected_under_shuttle() {
    let result = std::panic::catch_unwind(|| {
        shuttle::check_dfs(buggy_release_without_retiring_check_is_detected, Some(200));
    });
    assert!(
        result.is_err(),
        "the injected release bug must fail the model"
    );
}

#[test]
fn two_threads_share_one_slot_without_losing_a_wakeup_under_shuttle() {
    shuttle::check_random_with_seed(
        two_threads_share_one_slot_without_losing_a_wakeup,
        SEED_POOL,
        CI_ITERATIONS,
    );
}

#[test]
fn slot_storm_keeps_the_bound_under_shuttle() {
    shuttle::check_random_with_seed(slot_storm_keeps_the_bound, SEED_STORM, 30);
}
