//! The fresh-range barrier: install, defer, release, and its predicate wait.

use super::*;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

/// Liveness guard for the condition another thread sets.
const WAIT: Duration = Duration::from_secs(30);

/// A barrier defers only sequences above it, releases them in the order the
/// actor saw them, and refuses to install a second range.
#[test]
fn a_barrier_defers_only_above_itself_and_releases_in_order() {
    let gate = RangeGate::new(8);
    assert_eq!(gate.sequence(), None);
    {
        let mut allocation = gate.allocate();
        assert!(!allocation.busy(), "no range is installed yet");
        allocation.install(5, None);
    }
    assert_eq!(gate.sequence(), Some(5));
    {
        let mut second = gate.allocate();
        assert!(
            second.busy(),
            "a second fresh range finds the barrier taken"
        );
        // The caller that found it busy installs nothing.
        second.install(9, None);
    }
    assert_eq!(gate.sequence(), Some(5), "the first range still owns it");

    assert_eq!(
        gate.defer(4),
        Deferred::NoBarrier,
        "below the barrier publishes"
    );
    assert_eq!(gate.defer(6), Deferred::Accepted);
    assert_eq!(gate.defer(8), Deferred::Accepted);
    assert_eq!(gate.defer(7), Deferred::Accepted);
    assert_eq!(gate.sequence(), Some(5));
    assert_ne!(gate.sequence(), Some(6));

    assert_eq!(
        gate.release(),
        Some(vec![6, 8, 7]),
        "the deferred suffix comes back in the order it was deferred"
    );
    assert_eq!(gate.sequence(), None);
    assert_eq!(gate.defer(6), Deferred::NoBarrier);
    assert_eq!(gate.sequence(), None);
}

/// The flag is what keeps publications off the gate mutex: an allocation that
/// installs nothing lowers it again, and only the release of the range lowers
/// an installed one.
#[test]
fn the_flag_follows_the_installed_range() {
    let gate = RangeGate::new(4);
    let allocation = gate.allocate();
    assert!(
        gate.pending.raised(),
        "raised before the caller draws the range's sequence"
    );
    drop(allocation);
    assert!(!gate.pending.raised(), "no range was installed");
    gate.allocate().install(3, None);
    drop(gate.allocate());
    assert!(gate.pending.raised(), "range 3 is still unresolved");
    assert_eq!(gate.release(), Some(Vec::new()));
    assert!(!gate.pending.raised(), "range 3 was released");
}

/// The defer set is bounded by the sequencer window; an overflow is an
/// invariant violation the actor fail-stops on, never an unbounded push.
#[test]
fn the_defer_set_is_bounded() {
    let gate = RangeGate::new(2);
    gate.allocate().install(0, None);
    assert_eq!(gate.defer(1), Deferred::Accepted);
    assert_eq!(gate.defer(2), Deferred::Accepted);
    assert_eq!(
        gate.defer(3),
        Deferred::Overflow,
        "a third deferral exceeds the window bound"
    );
    assert_eq!(gate.release(), Some(vec![1, 2]), "the bound lost nothing");
}

/// A fresh-range caller parks until the barrier clears, its stop predicate
/// interrupts the wait, and a barrier that outlives the deadline reports the
/// timeout: the three outcomes of the predicate wait.
#[test]
fn wait_cleared_returns_on_release_stop_and_deadline() {
    let gate = Arc::new(RangeGate::new(4));
    gate.allocate().install(1, None);
    let cleared = {
        let gate = Arc::clone(&gate);
        thread::spawn(move || gate.wait_cleared(Instant::now() + WAIT, || false))
    };
    // Release from this thread: the waiter is either in the predicate loop or
    // about to be, and the notify under the guard covers both orders.
    assert_eq!(gate.release(), Some(Vec::new()));
    assert!(
        matches!(cleared.join().expect("waiter thread"), RangeWait::Cleared),
        "the release must clear the waiter"
    );

    // The stop predicate is evaluated under the guard, so a failure published
    // before the call is observed without parking.
    gate.allocate().install(2, None);
    assert!(
        matches!(
            gate.wait_cleared(Instant::now() + WAIT, || true),
            RangeWait::Stopped
        ),
        "a stop predicate interrupts the wait"
    );
    assert!(
        matches!(
            gate.wait_cleared(Instant::now() + Duration::from_millis(2), || false),
            RangeWait::TimedOut
        ),
        "an unresolved barrier past the deadline reports the timeout"
    );
    assert_eq!(
        gate.sequence(),
        Some(2),
        "neither an interruption nor a timeout clears the barrier"
    );
    assert_eq!(gate.release(), Some(Vec::new()));
}
