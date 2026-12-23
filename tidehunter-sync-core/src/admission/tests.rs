//! Grant order, shares and slot reserves of read admission.

use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use super::{Admit, ByteGate, Claim, OwnerBytes, RingPools};

fn later() -> Instant {
    Instant::now() + Duration::from_secs(60)
}

/// Poll step of a wait for a queued waiter. Miri interprets every thread on one
/// host thread and reads the host clock here, so a spinning poll takes time
/// from the deadlines of tests that run beside this one.
const POLL: Duration = Duration::from_millis(1);

/// Start a waiter for `bytes` and return once it is queued.
fn waiter(gate: &Arc<ByteGate>, bytes: &'static [OwnerBytes]) -> thread::JoinHandle<Admit> {
    let queued = gate.waiting();
    let worker = Arc::clone(gate);
    let handle = thread::spawn(move || worker.acquire(bytes, 100, later()));
    let deadline = Instant::now() + Duration::from_secs(60);
    while gate.waiting() == queued {
        assert!(!handle.is_finished(), "{bytes:?} did not wait");
        assert!(Instant::now() < deadline, "{bytes:?} did not queue");
        thread::sleep(POLL);
    }
    handle
}

fn granted(handle: thread::JoinHandle<Admit>) {
    match handle.join() {
        Ok(admitted) => assert_eq!(admitted, Admit::Granted { waited: true }),
        Err(panic) => std::panic::resume_unwind(panic),
    }
}

#[test]
fn a_read_above_the_limit_runs_alone() {
    let gate = Arc::new(ByteGate::new(2));
    let now = Admit::Granted { waited: false };
    assert_eq!(gate.acquire(&[(0, 10)], 100, later()), now);
    let large = waiter(&gate, &[(1, 500)]);
    gate.release(&[(0, 10)], 100);
    granted(large);
    assert_eq!(gate.used(), 100, "it takes the whole limit");
    let small = waiter(&gate, &[(0, 1)]);
    gate.release(&[(1, 500)], 100);
    granted(small);
    gate.release(&[(0, 1)], 100);
    assert_eq!(gate.used(), 0);
}

#[test]
fn a_waiter_over_its_share_is_passed_only_by_other_owners() {
    let gate = Arc::new(ByteGate::new(2));
    let now = Admit::Granted { waited: false };
    assert_eq!(gate.acquire(&[(0, 20)], 100, later()), now);
    // Owner 0 may hold at most 50 while it holds something.
    let older = waiter(&gate, &[(0, 40)]);
    assert_eq!(
        gate.acquire(&[(1, 30)], 100, later()),
        now,
        "another owner passes it"
    );
    // A small read of owner 0 would fit its share, but must not pass.
    let younger = waiter(&gate, &[(0, 5)]);
    gate.release(&[(0, 20)], 100);
    granted(older);
    granted(younger);
    gate.release(&[(0, 40)], 100);
    gate.release(&[(0, 5)], 100);
    gate.release(&[(1, 30)], 100);
    assert_eq!(gate.used(), 0);
}

#[test]
fn a_waiter_held_by_the_limit_is_passed_by_nobody() {
    let gate = Arc::new(ByteGate::new(3));
    let now = Admit::Granted { waited: false };
    assert_eq!(gate.acquire(&[(0, 50)], 100, later()), now);
    let large = waiter(&gate, &[(1, 80)]);
    // Owner 2 holds nothing and these bytes fit, but the large read is ahead.
    let small = waiter(&gate, &[(2, 10)]);
    assert_eq!(
        gate.waiting(),
        2,
        "the small read queued behind the large one"
    );
    gate.release(&[(0, 50)], 100);
    granted(large);
    granted(small);
    gate.release(&[(1, 80)], 100);
    gate.release(&[(2, 10)], 100);
    assert_eq!(gate.used(), 0);
}

#[test]
fn one_owner_takes_the_whole_limit() {
    let gate = ByteGate::new(1);
    let now = Admit::Granted { waited: false };
    assert_eq!(gate.acquire(&[(0, 60)], 100, later()), now);
    assert_eq!(gate.acquire(&[(0, 40)], 100, later()), now);
    gate.release(&[(0, 60)], 100);
    gate.release(&[(0, 40)], 100);
    assert_eq!(gate.used(), 0);
}

#[test]
fn a_waiter_that_times_out_lets_the_next_one_run() {
    let gate = Arc::new(ByteGate::new(1));
    let now = Admit::Granted { waited: false };
    assert_eq!(gate.acquire(&[(0, 50)], 100, later()), now);
    let short = Arc::clone(&gate);
    let blocked = thread::spawn(move || {
        short.acquire(&[(0, 80)], 100, Instant::now() + Duration::from_millis(50))
    });
    let deadline = Instant::now() + Duration::from_secs(60);
    while gate.waiting() == 0 && !blocked.is_finished() {
        assert!(Instant::now() < deadline, "the large read queues");
        thread::sleep(POLL);
    }
    // Queued behind the large one, or granted if that one already left.
    let small = gate.acquire(&[(0, 0)], 100, later());
    assert!(matches!(small, Admit::Granted { .. }), "{small:?}");
    assert_eq!(blocked.join().expect("thread completes"), Admit::TimedOut);
    gate.release(&[(0, 0)], 100);
    gate.release(&[(0, 50)], 100);
    assert_eq!(gate.used(), 0);
}

#[test]
fn close_fails_the_waiters() {
    let gate = Arc::new(ByteGate::new(1));
    assert_eq!(
        gate.acquire(&[(0, 100)], 100, later()),
        Admit::Granted { waited: false }
    );
    let parked = waiter(&gate, &[(0, 1)]);
    gate.close();
    assert_eq!(parked.join().expect("thread completes"), Admit::Closed);
    assert_eq!(gate.acquire(&[(0, 1)], 100, later()), Admit::Closed);
}

#[test]
fn every_owner_keeps_its_reserve() {
    // 16 slots and two owners: two slots each, twelve shared.
    let pools = RingPools::new(16, 2);
    assert_eq!(pools.reserve_slots(), 2);
    assert_eq!(pools.slots(), 16);
    let free = || false;
    let soon = || Instant::now();
    // Owner 0 takes every slot it can get.
    let held: Vec<usize> = std::iter::from_fn(|| match pools.checkout(0, Some(0), soon(), free) {
        Claim::Ring(slot) => Some(slot),
        _ => None,
    })
    .collect();
    assert_eq!(held.len(), 14, "the shared slots and its reserve");
    // Owner 1 still reads, a read of both owners is asked to split.
    assert_eq!(pools.checkout(0, None, soon(), free), Claim::Split);
    let Claim::Ring(first) = pools.checkout(0, Some(1), soon(), free) else {
        panic!("owner 1 keeps its reserve");
    };
    assert!(matches!(
        pools.checkout(0, Some(1), soon(), free),
        Claim::Ring(_)
    ));
    assert_eq!(
        pools.checkout(0, Some(1), soon(), free),
        Claim::TimedOut,
        "its reserve is full"
    );
    pools.release(first);
    assert_eq!(pools.checkout(0, Some(1), soon(), free), Claim::Ring(first));
    for slot in held {
        pools.release(slot);
    }
    assert!(matches!(
        pools.checkout(0, None, soon(), free),
        Claim::Ring(_)
    ));
}

#[test]
fn few_slots_stay_shared() {
    assert_eq!(
        RingPools::new(10, 5).reserve_slots(),
        1,
        "two slots per owner"
    );
    let pools = RingPools::new(1, 5);
    assert_eq!(pools.reserve_slots(), 0);
    let free = || false;
    let Claim::Ring(slot) = pools.checkout(0, None, Instant::now(), free) else {
        panic!("the slot is free");
    };
    assert_eq!(
        pools.checkout(0, None, Instant::now(), free),
        Claim::TimedOut,
        "without reserves a read of several owners waits"
    );
    pools.close();
    assert_eq!(pools.checkout(0, Some(3), later(), free), Claim::Stopped);
    pools.release(slot);
}
