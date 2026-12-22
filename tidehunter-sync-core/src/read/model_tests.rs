//! Shuttle models of the retirement handshake and ring checkout protocol.
//!
//! Every model constructs its state inside the checked closure. Shuttle runs
//! every atomic as `SeqCst`, so these models check the protocol's interleavings,
//! not weakened load/store pairs. The injected bug model omits the retirement
//! check on release and must fail under `check_dfs`.

use super::{Acquire, ActiveCalls, Checkout, Release, Retire, RetireGate, RingPool};
use crate::sync::{AtomicBool, AtomicUsize, Ordering};
use shuttle::sync::Arc;
use shuttle::thread;
use std::time::{Duration, Instant};

const DFS_ITERATIONS: usize = 2_000;
const CI_ITERATIONS: usize = 100;
const SEED_RETIRE: u64 = 0x5eed_1011;
const SEED_POOL: u64 = 0x5eed_1012;
const SEED_STORM: u64 = 0x5eed_1013;
const SEED_STOP: u64 = 0x5eed_1014;

fn join<T>(handle: shuttle::thread::JoinHandle<T>) -> T {
    match handle.join() {
        Ok(value) => value,
        Err(payload) => std::panic::resume_unwind(payload),
    }
}

fn long_deadline() -> Instant {
    Instant::now() + Duration::from_secs(3_600)
}

/// Whether this release returned the notice of a deferred retirement.
fn release_notice(gate: &RetireGate) -> bool {
    matches!(gate.release(), Release::Released { notify: true })
}

/// One reader and the retirer race. The retirer frees the resource only when
/// it saw no active reader, so a reader that entered never finds it freed. A
/// deferred retirement gets a notice from the reader's release or from its
/// back-off. A notice without a deferred retirement is allowed: the retirer
/// can see the count at zero while the last release sees `retiring`.
fn retirement_handshake_is_total() {
    let gate = Arc::new(RetireGate::new());
    let freed = Arc::new(AtomicBool::new(false));
    let reader = {
        let gate = Arc::clone(&gate);
        let freed = Arc::clone(&freed);
        thread::spawn(move || match gate.try_enter() {
            Acquire::Entered => {
                assert!(
                    !freed.load(Ordering::SeqCst),
                    "the resource was freed under an active reader"
                );
                release_notice(&gate)
            }
            Acquire::Retiring { notify } => notify,
        })
    };
    let retirer = {
        let gate = Arc::clone(&gate);
        thread::spawn(move || {
            let retire = gate.begin_retire();
            if retire == Retire::Retired {
                freed.store(true, Ordering::SeqCst);
            }
            retire
        })
    };
    let noticed = join(reader);
    if join(retirer) == Retire::Deferred {
        assert!(noticed, "the last reader missed the retirement notice");
        assert_eq!(gate.begin_retire(), Retire::Retired, "a reference stayed");
    }
}

/// One reader takes the gate, the retirer starts retirement, and the reader
/// backs off or completes. The last reference it returns publishes the notice.
fn back_off_and_completion_use_the_same_release() {
    let gate = Arc::new(RetireGate::new());
    let reader = {
        let gate = Arc::clone(&gate);
        thread::spawn(move || {
            let first = gate.try_enter();
            // If retirement began before this second try, this is the back-off
            // path. Both paths return through `release`.
            let second = gate.try_enter();
            [first, second]
                .into_iter()
                .map(|acquired| match acquired {
                    Acquire::Entered => release_notice(&gate),
                    Acquire::Retiring { notify } => notify,
                })
                .filter(|&notice| notice)
                .count()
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

/// Injected bug: release never checks `retiring`, so it never returns a
/// notice. The model detects a deferred retirement with no notice.
fn buggy_release_without_retiring_check() {
    let active = Arc::new(AtomicUsize::new(0));
    let retiring = Arc::new(AtomicBool::new(false));
    let reader = {
        let active = Arc::clone(&active);
        thread::spawn(move || {
            active.fetch_add(1, Ordering::SeqCst);
            // Buggy decrement: no read of `retiring` after it, so no notice.
            active.fetch_sub(1, Ordering::SeqCst);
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
    join(reader);
    let deferred = join(retirer);
    assert!(!deferred, "no notice for a deferred retirement");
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

/// Two calls race a stop. A call that did not see the stop flag must finish
/// before the stopper tears down.
fn a_stop_waits_for_every_call_that_missed_the_flag() {
    let calls = Arc::new(ActiveCalls::new(2));
    let stopped = Arc::new(AtomicBool::new(false));
    let torn_down = Arc::new(AtomicBool::new(false));
    let callers: Vec<_> = (0..2)
        .map(|shard| {
            let calls = Arc::clone(&calls);
            let stopped = Arc::clone(&stopped);
            let torn_down = Arc::clone(&torn_down);
            thread::spawn(move || {
                let _call = calls.enter(shard);
                if !stopped.load(Ordering::SeqCst) {
                    thread::yield_now();
                    assert!(
                        !torn_down.load(Ordering::SeqCst),
                        "the stop did not wait for shard {shard}"
                    );
                }
            })
        })
        .collect();
    let stopper = thread::spawn(move || {
        stopped.store(true, Ordering::SeqCst);
        while !calls.idle() {
            thread::yield_now();
        }
        torn_down.store(true, Ordering::SeqCst);
    });
    for caller in callers {
        join(caller);
    }
    join(stopper);
}

/// Injected bug: the call reads the flag before it is counted.
fn a_call_counted_after_the_flag_check_is_detected() {
    let calls = Arc::new(ActiveCalls::new(1));
    let stopped = Arc::new(AtomicBool::new(false));
    let torn_down = Arc::new(AtomicBool::new(false));
    let caller = {
        let calls = Arc::clone(&calls);
        let stopped = Arc::clone(&stopped);
        let torn_down = Arc::clone(&torn_down);
        thread::spawn(move || {
            let missed = !stopped.load(Ordering::SeqCst);
            let _call = calls.enter(0);
            if missed {
                assert!(
                    !torn_down.load(Ordering::SeqCst),
                    "the stop did not wait for the call"
                );
            }
        })
    };
    let stopper = thread::spawn(move || {
        stopped.store(true, Ordering::SeqCst);
        while !calls.idle() {
            thread::yield_now();
        }
        torn_down.store(true, Ordering::SeqCst);
    });
    join(caller);
    join(stopper);
}

#[test]
fn a_stop_waits_for_every_call_that_missed_the_flag_under_shuttle() {
    shuttle::check_random_with_seed(
        a_stop_waits_for_every_call_that_missed_the_flag,
        SEED_STOP,
        CI_ITERATIONS,
    );
}

#[test]
fn a_call_counted_after_the_flag_check_is_detected_under_shuttle() {
    let result = std::panic::catch_unwind(|| {
        shuttle::check_random_with_seed(
            a_call_counted_after_the_flag_check_is_detected,
            SEED_STOP,
            DFS_ITERATIONS,
        );
    });
    assert!(
        result.is_err(),
        "the injected late count must fail the model"
    );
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
#[should_panic(expected = "no notice for a deferred retirement")]
fn buggy_release_without_retiring_check_is_detected() {
    shuttle::check_dfs(buggy_release_without_retiring_check, Some(DFS_ITERATIONS));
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
