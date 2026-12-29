//! Loom model of the floor's cover and wake-up.
//!
//! Loom's `Condvar::wait_timeout` never times out, so a lost wake-up is a
//! deadlock that Loom reports.

use super::{FloorWait, PublishedFloor};
use crate::sync::{Arc, AtomicU64, Ordering};
use loom::model::Builder;
use loom::thread;
use std::time::{Duration, Instant};

impl PublishedFloor {
    /// The weakened advance: the negative control that shows the cover's
    /// `Release` store carries the publication.
    fn advance_relaxed(&self, from: u64, to: u64) {
        self.advance_with(from, to, Ordering::Relaxed);
    }
}

const PREEMPTIONS: usize = 3;

/// A waiter for sequence 2 and the publisher that crosses it. The waiter must
/// wake, and the publication below the cover must be visible to it.
fn cover(weaken: bool) {
    let mut model = Builder::new();
    model.preemption_bound = Some(PREEMPTIONS);
    model.check(move || {
        let floor = Arc::new(PublishedFloor::new(0));
        let published = Arc::new(AtomicU64::new(0));
        let waiter = {
            let floor = Arc::clone(&floor);
            let published = Arc::clone(&published);
            thread::spawn(move || {
                // Never expires in the model: `wait_timeout` does not time out.
                let deadline = Instant::now() + Duration::from_secs(3_600);
                while floor.wait_until(2, deadline, || false).0 != FloorWait::Covered {}
                // Relaxed: the cover's Acquire load must carry it.
                assert_eq!(
                    published.load(Ordering::Relaxed),
                    1,
                    "the cover was observed without its publication"
                );
            })
        };
        published.store(1, Ordering::Relaxed);
        if weaken {
            floor.advance_relaxed(0, 2);
        } else {
            floor.advance(0, 2);
        }
        if let Err(panic) = waiter.join() {
            std::panic::resume_unwind(panic);
        }
    });
}

#[test]
fn loom_floor_cover_wakes_and_carries_the_publication() {
    cover(false);
}

#[test]
#[should_panic(expected = "the cover was observed without its publication")]
fn loom_relaxed_floor_advance_is_detected() {
    cover(true);
}
