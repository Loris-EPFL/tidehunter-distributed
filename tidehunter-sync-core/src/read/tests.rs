//! Unit coverage for the retirement handshake and bounded ring pool.

use super::{Acquire, Checkout, Release, Retire, RetireGate, RingPool};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

/// Liveness guard: far past any scheduling delay of the awaited event.
const WAIT: Duration = Duration::from_secs(120);

fn deadline() -> Instant {
    Instant::now() + WAIT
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
