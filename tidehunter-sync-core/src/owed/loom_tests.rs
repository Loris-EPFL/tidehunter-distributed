//! Loom model of the owed-work count: the `Release`/`Acquire` pair of a finish,
//! which shuttle cannot check.

use super::Owed;
use crate::sync::Arc;
use loom::model::Builder;
use loom::thread;

const PREEMPTIONS: usize = 3;

/// One item is owed while another thread starts and finishes a second one, on
/// its own shard.
fn a_held_item_stays_counted(weaken: bool) {
    let mut model = Builder::new();
    model.preemption_bound = Some(PREEMPTIONS);
    model.check(move || {
        let owed = Arc::new(Owed::new(2));
        owed.start(0);
        let other = {
            let owed = Arc::clone(&owed);
            thread::spawn(move || {
                owed.start(1);
                if weaken {
                    owed.finish_relaxed(1);
                } else {
                    owed.finish(1);
                }
            })
        };
        assert!(owed.count() >= 1, "the held item was counted away");
        if let Err(panic) = other.join() {
            std::panic::resume_unwind(panic);
        }
    });
}

#[test]
fn loom_a_finish_brings_its_start_with_it() {
    a_held_item_stays_counted(false);
}

#[test]
#[should_panic(expected = "the held item was counted away")]
fn loom_relaxed_finish_is_detected() {
    a_held_item_stays_counted(true);
}
