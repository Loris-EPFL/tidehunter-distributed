//! Shuttle models of the ledger protocol with the queue a caller puts behind it:
//! grants never exceed a limit, and a waiter that fits is woken.

#![expect(clippy::expect_used, reason = "a model fails by panicking")]

use super::{Charge, Ledger, Limits};
use crate::sync::{Arc, AtomicUsize, Condvar, Mutex, Ordering, PoisonError};
use shuttle::thread;

const ITERATIONS: usize = 200_000;
const SEED: u64 = 0x1ed9_e400;

#[derive(Clone, Copy, PartialEq)]
enum Fault {
    None,
    /// A release reads the gate before it subtracts.
    GateReadFirst,
    /// A grant that did not fit is taken back without serving the queue.
    UnservedUndo,
}

struct Admission {
    ledger: Ledger,
    limits: Limits,
    /// The queued waiter's charge and whether it was granted.
    queue: Mutex<(Option<Charge>, bool)>,
    granted: Condvar,
    /// Requests held by granted callers, as the callers see them.
    holding: AtomicUsize,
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
        Arc::new(Self {
            ledger: Ledger::new(0),
            limits: Limits {
                requests: capacity,
                bytes: 0,
                slots: 0,
                share: 0,
                owner_bytes: 0,
            },
            queue: Mutex::new((None, false)),
            granted: Condvar::new(),
            holding: AtomicUsize::new(0),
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
        let charge = charge(requests);
        if self.ledger.open() && self.take(&charge) {
            self.held(requests);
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
        drop(queue);
        self.held(requests);
    }

    /// The non-blocking path: a failed take serves the queue.
    fn offer(&self, requests: usize) {
        let charge = charge(requests);
        if !self.ledger.open() {
            return;
        }
        if self.take(&charge) {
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
        thread::spawn(move || admission.offer(2))
    };
    let waiter = {
        let admission = Arc::clone(&admission);
        thread::spawn(move || admission.acquire(1))
    };
    oversized.join().expect("the oversized take finishes");
    waiter.join().expect("the waiter finishes");
}

fn contended_grants_stay_within_the_limit() {
    let admission = Admission::new(2, Fault::None);
    let callers: Vec<_> = [1, 2, 1]
        .into_iter()
        .map(|requests| {
            let admission = Arc::clone(&admission);
            thread::spawn(move || {
                admission.offer(requests);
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
