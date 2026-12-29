//! Loom model of the dirty flag's hand-off to the promotion thread.

use super::DirtyFlag;
use crate::sync::{Arc, AtomicU64, Ordering};
use loom::model::Builder;
use loom::thread;

impl DirtyFlag {
    /// The weakened mark: the negative control of the model.
    fn mark_relaxed(&self) -> bool {
        self.mark_with(Ordering::Relaxed)
    }
}

const PREEMPTIONS: usize = 3;

/// A producer stages, then marks; a `take` that sees the mark sees the staging.
fn hand_off(weaken: bool) {
    let mut model = Builder::new();
    model.preemption_bound = Some(PREEMPTIONS);
    model.check(move || {
        let flag = Arc::new(DirtyFlag::new());
        let staged = Arc::new(AtomicU64::new(0));
        let producer = {
            let flag = Arc::clone(&flag);
            let staged = Arc::clone(&staged);
            thread::spawn(move || {
                // Relaxed: the flag's ordering alone must publish it.
                staged.store(1, Ordering::Relaxed);
                if weaken {
                    flag.mark_relaxed();
                } else {
                    flag.mark();
                }
            })
        };
        if flag.take() {
            assert_eq!(
                staged.load(Ordering::Relaxed),
                1,
                "a taken mark exposed no staged update"
            );
        }
        if let Err(panic) = producer.join() {
            std::panic::resume_unwind(panic);
        }
    });
}

#[test]
fn loom_dirty_mark_publishes_the_staging() {
    hand_off(false);
}

#[test]
#[should_panic(expected = "a taken mark exposed no staged update")]
fn loom_relaxed_dirty_mark_is_detected() {
    hand_off(true);
}
