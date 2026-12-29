//! Unit coverage for the retirement handshake and bounded ring pool.

use super::{Acquire, ActiveCalls, Checkout, Release, Retire, RetireGate, RingPool};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

impl RingPool {
    /// Waiters registered under the gate now.
    fn waiters(&self) -> usize {
        // Relaxed: a test polls this as progress evidence.
        self.waiters.load(Ordering::Relaxed)
    }
}

/// Liveness guard: far past any scheduling delay of the awaited event.
const WAIT: Duration = Duration::from_secs(120);

fn deadline() -> Instant {
    Instant::now() + WAIT
}

/// The stop handshake with real threads, so that Miri checks that the stopper
/// sees what a call wrote before it left. The writes are `Relaxed`: only the
/// handshake orders them.
#[test]
fn a_stop_sees_the_work_of_every_call_that_missed_the_flag() {
    let calls = Arc::new(ActiveCalls::new(2));
    let stopped = Arc::new(AtomicBool::new(false));
    let done: Arc<[AtomicBool; 2]> = Arc::default();
    let callers: Vec<_> = (0..2)
        .map(|shard| {
            let calls = Arc::clone(&calls);
            let stopped = Arc::clone(&stopped);
            let done = Arc::clone(&done);
            thread::spawn(move || {
                let _call = calls.enter(shard);
                let missed = !stopped.load(Ordering::SeqCst);
                if missed {
                    done[shard].store(true, Ordering::Relaxed);
                }
                missed
            })
        })
        .collect();
    stopped.store(true, Ordering::SeqCst);
    while !calls.idle() {
        thread::yield_now();
    }
    let seen = [0, 1].map(|shard: usize| done[shard].load(Ordering::Relaxed));
    for (shard, caller) in callers.into_iter().enumerate() {
        let missed = caller.join().unwrap();
        assert_eq!(
            seen[shard], missed,
            "shard {shard}: the stop did not see the work of a call it had to wait for"
        );
    }
}

#[test]
fn retire_gate_retires_an_idle_slot() {
    let gate = RetireGate::new();
    assert_eq!(gate.begin_retire(), Retire::Retired);
    assert!(matches!(gate.try_enter(), Acquire::Retiring { .. }));
    assert_eq!(gate.active(), 0);
}

#[test]
fn retire_gate_defers_and_release_notifies_after_last_reader() {
    let gate = Arc::new(RetireGate::new());
    assert_eq!(gate.try_enter(), Acquire::Entered);
    assert_eq!(gate.begin_retire(), Retire::Deferred);
    let second = Arc::clone(&gate);
    let handle = thread::spawn(move || second.try_enter());
    assert!(matches!(handle.join().unwrap(), Acquire::Retiring { .. }));
    assert_eq!(gate.release(), Release::Released { notify: true });
    assert_eq!(gate.release(), Release::Underflow);
}

#[test]
fn ring_pool_reuses_a_slot_and_handoff_is_bounded() {
    let pool = Arc::new(RingPool::new(1));
    let slot = pool.try_checkout(0).expect("free slot");
    assert!(pool.try_checkout(0).is_none());
    pool.release(slot);
    assert_eq!(pool.try_checkout(0), Some(0));

    let waiting = {
        let pool = Arc::clone(&pool);
        thread::spawn(move || pool.checkout_until(0, deadline(), || false))
    };
    let until = deadline();
    while pool.waiters() == 0 {
        assert!(Instant::now() < until, "waiter registered");
        thread::yield_now();
    }
    pool.release(0);
    assert!(matches!(waiting.join().unwrap(), Checkout::Ring(0)));
}

#[test]
fn ring_pool_timeout_and_close_return_without_a_slot() {
    let pool = Arc::new(RingPool::new(1));
    assert_eq!(pool.try_checkout(0), Some(0));
    assert_eq!(
        pool.checkout_until(0, Instant::now(), || false),
        Checkout::TimedOut
    );
    let pool2 = Arc::clone(&pool);
    let waiter = thread::spawn(move || pool2.checkout_until(0, deadline(), || false));
    let until = deadline();
    while pool.waiters() == 0 {
        assert!(Instant::now() < until, "waiter registered");
        thread::yield_now();
    }
    pool.close();
    assert_eq!(waiter.join().unwrap(), Checkout::Stopped);
}
