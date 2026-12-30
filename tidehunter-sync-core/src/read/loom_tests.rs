//! Loom model of the unsaturated ring checkout.

use super::RingPool;
use crate::sync::{Arc, AtomicUsize, Ordering};
use loom::thread;

impl RingPool {
    /// The weakened checkout: the negative control that shows `try_checkout`
    /// carries the previous owner's work to the next one.
    fn try_checkout_relaxed(&self, hint: usize) -> Option<usize> {
        self.claim(hint, Ordering::Relaxed, Ordering::Relaxed)
    }
}

/// Uses the only ring if it is free. The load and store stand for the owner's
/// work on the ring: only the checkout orders two owners.
fn use_ring(pool: &RingPool, work: &AtomicUsize, weaken: bool) -> usize {
    let slot = if weaken {
        pool.try_checkout_relaxed(0)
    } else {
        pool.try_checkout(0)
    };
    let Some(slot) = slot else {
        return 0;
    };
    work.store(work.load(Ordering::Relaxed) + 1, Ordering::Relaxed);
    pool.release(slot);
    1
}

/// The CAS of a checkout reads the newest slot value under any ordering, so
/// only the happens-before edge from `release` rests on `AcqRel`: without it a
/// new owner can miss the previous owner's work.
fn handoff(weaken: bool) {
    loom::model(move || {
        let pool = Arc::new(RingPool::new(1));
        let work = Arc::new(AtomicUsize::new(0));
        let other = {
            let (pool, work) = (Arc::clone(&pool), Arc::clone(&work));
            thread::spawn(move || use_ring(&pool, &work, weaken))
        };
        let mine = use_ring(&pool, &work, weaken);
        let theirs = match other.join() {
            Ok(uses) => uses,
            Err(panic) => std::panic::resume_unwind(panic),
        };
        assert_eq!(
            work.load(Ordering::Relaxed),
            mine + theirs,
            "an owner missed the previous owner's work"
        );
    });
}

#[test]
fn loom_checkout_carries_the_previous_owners_work() {
    handoff(false);
}

#[test]
#[should_panic(expected = "an owner missed the previous owner's work")]
fn loom_relaxed_checkout_is_detected() {
    handoff(true);
}
