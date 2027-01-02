//! Shuttle models of the ledger protocol with the queue a caller puts behind it:
//! grants never exceed a limit, a waiter that fits is woken, and no later caller
//! passes a queued one.

#![expect(clippy::expect_used, reason = "a model fails by panicking")]

use super::{Charge, Ledger, Limits};
use crate::sync::{Arc, AtomicUsize, Condvar, Mutex, Ordering, PoisonError};
use shuttle::thread;

impl Ledger {
    /// [`Self::release`] with the gate read before the subtraction, the lost
    /// wake-up that the model detects.
    fn release_reading_the_gate_first(&self, part: &Charge) -> bool {
        let serve = !self.open();
        assert!(self.subtract(part), "the model releases what it holds");
        serve
    }
}

const ITERATIONS: usize = 200_000;
const SEED: u64 = 0x1ed9_e400;

#[derive(Clone, Copy, PartialEq)]
enum Fault {
    None,
    /// A release reads the gate before it subtracts.
    GateReadFirst,
    /// A grant that did not fit is taken back without serving the queue.
    UnservedUndo,
    /// A caller takes without reading the gate.
    IgnoredGate,
}

struct Admission {
    ledger: Ledger,
    limits: Limits,
    /// The queued waiter's charge and whether it was granted.
    queue: Mutex<(Option<Charge>, bool)>,
    granted: Condvar,
    /// Requests held by granted callers, as the callers see them.
    holding: AtomicUsize,
    /// Bytes held by granted callers, as the callers see them.
    holding_bytes: AtomicUsize,
    fault: Fault,
}

fn charge(requests: usize) -> Charge {
    Charge {
        requests,
        ..Charge::default()
    }
}

impl Admission {
    fn new(capacity: usize, fault: Fault) -> Arc<Self> {
        Self::with_bytes(capacity, 0, fault)
    }

    fn with_bytes(capacity: usize, bytes: usize, fault: Fault) -> Arc<Self> {
        Arc::new(Self {
            ledger: Ledger::new(0),
            limits: Limits {
                requests: capacity,
                bytes,
                slots: 0,
                share: 0,
                owner_bytes: 0,
            },
            queue: Mutex::new((None, false)),
            granted: Condvar::new(),
            holding: AtomicUsize::new(0),
            holding_bytes: AtomicUsize::new(0),
            fault,
        })
    }

    fn take(&self, charge: &Charge) -> bool {
        self.ledger.try_take(charge, &self.limits, |_, _| true)
    }

    fn serve(&self, queue: &mut (Option<Charge>, bool)) {
        if let Some(waiting) = queue.0
            && self.take(&waiting)
        {
            *queue = (None, true);
            self.ledger.lower(1);
            self.granted.notify_one();
        }
    }

    fn lock_and_serve(&self) {
        self.serve(&mut self.queue.lock().unwrap_or_else(PoisonError::into_inner));
    }

    fn held(&self, requests: usize) {
        let held = self.holding.fetch_add(requests, Ordering::SeqCst) + requests;
        assert!(
            held <= self.limits.requests,
            "grants exceed the limit: {held} of {}",
            self.limits.requests
        );
    }

    fn release(&self, requests: usize) {
        self.holding.fetch_sub(requests, Ordering::SeqCst);
        let charge = charge(requests);
        let serve = if self.fault == Fault::GateReadFirst {
            self.ledger.release_reading_the_gate_first(&charge)
        } else {
            self.ledger.release(&charge).expect("held")
        };
        if serve {
            self.lock_and_serve();
        }
    }

    /// The blocking path: fast path, else raise, retry and park.
    fn acquire(&self, requests: usize) {
        self.acquire_charge(charge(requests));
        self.held(requests);
    }

    fn acquire_charge(&self, charge: Charge) {
        if self.ledger.open() && self.take(&charge) {
            return;
        }
        let mut queue = self.queue.lock().unwrap_or_else(PoisonError::into_inner);
        self.ledger.raise();
        if self.take(&charge) {
            self.ledger.lower(1);
        } else {
            *queue = (Some(charge), false);
            while !queue.1 {
                queue = self
                    .granted
                    .wait(queue)
                    .unwrap_or_else(PoisonError::into_inner);
            }
        }
    }

    /// Records bytes a caller was granted: above the limit only alone.
    fn held_bytes(&self, bytes: usize) {
        let held = self.holding_bytes.fetch_add(bytes, Ordering::SeqCst) + bytes;
        assert!(
            held <= self.limits.bytes || held == bytes,
            "{bytes} bytes granted while {} were held",
            held - bytes
        );
    }

    fn release_bytes(&self, charge: &Charge) {
        self.holding_bytes.fetch_sub(charge.bytes, Ordering::SeqCst);
        let serve = if self.fault == Fault::GateReadFirst {
            self.ledger.release_reading_the_gate_first(charge)
        } else {
            self.ledger.release(charge).expect("held")
        };
        if serve {
            self.lock_and_serve();
        }
    }

    /// Queues a waiter for `requests`, which must not fit, as `acquire` does
    /// before it parks.
    fn queue_waiter(&self, requests: usize) {
        let mut queue = self.queue.lock().unwrap_or_else(PoisonError::into_inner);
        self.ledger.raise();
        assert!(!self.take(&charge(requests)), "the waiter does not fit");
        *queue = (Some(charge(requests)), false);
    }

    /// The non-blocking path: a failed take serves the queue. `after_a_waiter`
    /// marks a call that starts with a waiter queued, which must not take
    /// before it.
    fn offer(&self, requests: usize, after_a_waiter: bool) {
        let charge = charge(requests);
        if self.fault != Fault::IgnoredGate && !self.ledger.open() {
            return;
        }
        if self.take(&charge) {
            if after_a_waiter {
                let queue = self.queue.lock().unwrap_or_else(PoisonError::into_inner);
                assert!(queue.0.is_none(), "a later caller passed a queued waiter");
            }
            self.held(requests);
            self.release(requests);
        } else if self.fault != Fault::UnservedUndo && !self.ledger.open() {
            self.lock_and_serve();
        }
    }
}

/// A waiter behind a holder gets the capacity the holder releases.
fn a_release_wakes_the_waiter(fault: Fault) {
    let admission = Admission::new(1, fault);
    admission.acquire(1);
    let waiter = {
        let admission = Arc::clone(&admission);
        thread::spawn(move || admission.acquire(1))
    };
    admission.release(1);
    waiter.join().expect("the waiter finishes");
}

/// Capacity is free for the waiter for the whole run; an oversized take that
/// fails must not leave it asleep.
fn an_undone_take_wakes_the_waiter(fault: Fault) {
    let admission = Admission::new(2, fault);
    admission.acquire(1);
    let oversized = {
        let admission = Arc::clone(&admission);
        thread::spawn(move || admission.offer(2, false))
    };
    let waiter = {
        let admission = Arc::clone(&admission);
        thread::spawn(move || admission.acquire(1))
    };
    oversized.join().expect("the oversized take finishes");
    waiter.join().expect("the waiter finishes");
}

/// A release frees capacity for the queued waiter; a caller that comes while it
/// is queued must not take it.
fn a_later_caller_does_not_pass_a_queued_waiter(fault: Fault) {
    let admission = Admission::new(1, fault);
    admission.acquire(1);
    admission.queue_waiter(1);
    let later = {
        let admission = Arc::clone(&admission);
        thread::spawn(move || admission.offer(1, true))
    };
    admission.release(1);
    later.join().expect("the later caller finishes");
}

fn contended_grants_stay_within_the_limit() {
    let admission = Admission::new(2, Fault::None);
    let callers: Vec<_> = [1, 2, 1]
        .into_iter()
        .map(|requests| {
            let admission = Arc::clone(&admission);
            thread::spawn(move || {
                admission.offer(requests, false);
            })
        })
        .collect();
    admission.acquire(1);
    admission.release(1);
    for caller in callers {
        caller.join().expect("the caller finishes");
    }
    assert_eq!(admission.ledger.held(), (0, 0, 0));
    assert!(admission.ledger.open());
}

/// A grant above the byte limit waits until no byte is held, then runs alone:
/// no smaller grant joins it, and the release that empties the budget wakes it.
fn an_oversized_grant_runs_alone(fault: Fault) {
    let admission = Admission::with_bytes(3, 4, fault);
    let bytes = |bytes| Charge {
        requests: 1,
        bytes,
        ..Charge::default()
    };
    admission.acquire_charge(bytes(1));
    admission.held_bytes(1);
    let oversized = {
        let admission = Arc::clone(&admission);
        thread::spawn(move || {
            admission.acquire_charge(bytes(8));
            admission.held_bytes(8);
            admission.release_bytes(&bytes(8));
        })
    };
    let small = {
        let admission = Arc::clone(&admission);
        thread::spawn(move || {
            let charge = bytes(2);
            if admission.ledger.open() && admission.take(&charge) {
                admission.held_bytes(2);
                admission.release_bytes(&charge);
            } else if !admission.ledger.open() {
                admission.lock_and_serve();
            }
        })
    };
    admission.release_bytes(&bytes(1));
    oversized.join().expect("the oversized grant finishes");
    small.join().expect("the small take finishes");
    assert_eq!(admission.ledger.held(), (0, 0, 0));
}

#[test]
fn ledger_oversized_grant_runs_alone() {
    shuttle::check_dfs(
        || an_oversized_grant_runs_alone(Fault::None),
        Some(ITERATIONS),
    );
}

/// The model sees the oversized waiter left asleep behind a held byte.
#[test]
#[should_panic(expected = "deadlock!")]
fn ledger_oversized_waiter_with_a_lost_release_is_detected() {
    shuttle::check_dfs(
        || an_oversized_grant_runs_alone(Fault::GateReadFirst),
        Some(ITERATIONS),
    );
}

#[test]
fn ledger_release_wakes_the_waiter() {
    shuttle::check_dfs(|| a_release_wakes_the_waiter(Fault::None), Some(ITERATIONS));
}

#[test]
fn ledger_undone_take_wakes_the_waiter() {
    shuttle::check_dfs(
        || an_undone_take_wakes_the_waiter(Fault::None),
        Some(ITERATIONS),
    );
}

#[test]
fn ledger_queued_waiter_is_not_passed() {
    shuttle::check_dfs(
        || a_later_caller_does_not_pass_a_queued_waiter(Fault::None),
        Some(ITERATIONS),
    );
}

#[test]
#[should_panic(expected = "a later caller passed a queued waiter")]
fn ledger_take_without_the_gate_is_detected() {
    shuttle::check_dfs(
        || a_later_caller_does_not_pass_a_queued_waiter(Fault::IgnoredGate),
        Some(ITERATIONS),
    );
}

#[test]
fn ledger_grants_stay_within_the_limit() {
    shuttle::check_random_with_seed(contended_grants_stay_within_the_limit, SEED, ITERATIONS);
}

#[test]
#[should_panic(expected = "deadlock!")]
fn ledger_gate_read_before_the_subtraction_is_detected() {
    shuttle::check_dfs(
        || a_release_wakes_the_waiter(Fault::GateReadFirst),
        Some(ITERATIONS),
    );
}

#[test]
#[should_panic(expected = "deadlock!")]
fn ledger_unserved_undo_is_detected() {
    shuttle::check_dfs(
        || an_undone_take_wakes_the_waiter(Fault::UnservedUndo),
        Some(ITERATIONS),
    );
}
