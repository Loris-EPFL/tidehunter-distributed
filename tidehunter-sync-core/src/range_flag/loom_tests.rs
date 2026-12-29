//! Loom model of the range-pending flag: a publication above a range applies
//! only after the range's clear of its cells.

use super::RangeFlag;
use crate::sync::{Arc, AtomicU64, Mutex, Ordering, PoisonError};
use loom::model::Builder;
use loom::thread;

impl RangeFlag {
    /// The weakened lower: the negative control of the model.
    fn lower_relaxed(&self) {
        self.lower_with(Ordering::Relaxed);
    }
}

const PREEMPTIONS: usize = 3;

struct Barrier {
    flag: RangeFlag,
    next: AtomicU64,
    /// Sequence of the unresolved range.
    range: Mutex<Option<u64>>,
    /// Set by the range's clear of its cells.
    cleared: AtomicU64,
}

fn behind_the_range(weaken: bool) {
    let mut model = Builder::new();
    model.preemption_bound = Some(PREEMPTIONS);
    model.check(move || {
        let barrier = Arc::new(Barrier {
            flag: RangeFlag::new(),
            next: AtomicU64::new(0),
            range: Mutex::new(None),
            cleared: AtomicU64::new(0),
        });
        let publication = {
            let barrier = Arc::clone(&barrier);
            thread::spawn(move || {
                // AcqRel: the engine's sequence draw.
                let sequence = barrier.next.fetch_add(1, Ordering::AcqRel);
                // Sequence 1 means the range drew 0 before this publication.
                if sequence != 1 {
                    return;
                }
                let held = barrier.flag.raised()
                    && barrier
                        .range
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .is_some();
                if !held {
                    // Relaxed: the flag or the mutex must carry the clear.
                    assert_eq!(
                        barrier.cleared.load(Ordering::Relaxed),
                        1,
                        "a publication applied ahead of the range's clear"
                    );
                }
            })
        };
        let drew = {
            let mut range = barrier.range.lock().unwrap_or_else(PoisonError::into_inner);
            barrier.flag.raise();
            let sequence = barrier.next.fetch_add(1, Ordering::AcqRel);
            *range = Some(sequence);
            sequence
        };
        // The range applies: it clears its cells, then releases the barrier.
        barrier.cleared.store(1, Ordering::Relaxed);
        {
            let mut range = barrier.range.lock().unwrap_or_else(PoisonError::into_inner);
            if *range == Some(drew) {
                *range = None;
            }
            if weaken {
                barrier.flag.lower_relaxed();
            } else {
                barrier.flag.lower();
            }
        }
        if let Err(panic) = publication.join() {
            std::panic::resume_unwind(panic);
        }
    });
}

#[test]
fn loom_publication_stays_behind_the_range() {
    behind_the_range(false);
}

#[test]
#[should_panic(expected = "a publication applied ahead of the range's clear")]
fn loom_relaxed_range_flag_lower_is_detected() {
    behind_the_range(true);
}
