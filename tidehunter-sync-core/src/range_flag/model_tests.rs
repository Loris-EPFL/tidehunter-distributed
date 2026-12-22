//! Shuttle models of the range-pending flag.
//!
//! The model is the engine's barrier reduced to what the ordering needs: the
//! sequence counter, the barrier state under its mutex and the index as the
//! list of sequences in the order they applied.
//!
//! Invariant: no sequence above an unresolved range applies before the range.
//!
//! `shuttle` executes every atomic operation as `SeqCst` (`shuttle-std
//! 0.1.5`), so the models check the order of the steps, not the
//! `Release`/`Acquire` pairing. The injected bug is the order itself: the flag
//! raised after the range drew its sequence.

use super::RangeFlag;
use crate::sync::{AtomicU64, Mutex, Ordering};
use shuttle::sync::Arc;
use shuttle::thread;

/// Exhaustive bound; the two-thread state is tiny.
const DFS_ITERATIONS: usize = 10_000;

#[derive(Clone, Copy)]
enum Raise {
    BeforeDraw,
    AfterDraw,
}

struct Barrier {
    flag: RangeFlag,
    next: AtomicU64,
    /// Sequence of the unresolved range.
    range: Mutex<Option<u64>>,
    /// Sequences in the order their index changes applied.
    applied: Mutex<Vec<u64>>,
}

impl Barrier {
    fn new() -> Self {
        Self {
            flag: RangeFlag::new(),
            next: AtomicU64::new(0),
            range: Mutex::new(None),
            applied: Mutex::new(Vec::new()),
        }
    }

    fn apply(&self, sequence: u64) {
        if let Ok(mut applied) = self.applied.lock() {
            applied.push(sequence);
        }
    }

    /// A range caller, then the tracker: draw under the barrier mutex, publish
    /// the range and release the barrier. Returns the range's sequence.
    fn drop_range(&self, raise: Raise) -> Option<u64> {
        let sequence = {
            let mut range = self.range.lock().ok()?;
            if matches!(raise, Raise::BeforeDraw) {
                self.flag.raise();
            }
            let sequence = self.next.fetch_add(1, Ordering::AcqRel);
            if matches!(raise, Raise::AfterDraw) {
                self.flag.raise();
            }
            *range = Some(sequence);
            sequence
        };
        self.apply(sequence);
        let mut range = self.range.lock().ok()?;
        *range = None;
        self.flag.lower();
        Some(sequence)
    }

    /// A publication: draw a sequence, then apply it unless the barrier holds it
    /// back (the engine defers it to the tracker).
    fn publish(&self) {
        let sequence = self.next.fetch_add(1, Ordering::AcqRel);
        if self.flag.raised()
            && self
                .range
                .lock()
                .is_ok_and(|range| range.is_some_and(|range| sequence > range))
        {
            return;
        }
        self.apply(sequence);
    }
}

fn publications_stay_behind_the_range(raise: Raise) {
    let barrier = Arc::new(Barrier::new());
    let writer = {
        let barrier = Arc::clone(&barrier);
        thread::spawn(move || barrier.publish())
    };
    let range = barrier.drop_range(raise);
    // A writer panic is its own model failure; shuttle reports it.
    let _ = writer.join();
    let applied = barrier.applied.lock().map(|applied| applied.clone());
    let (Some(range), Ok(applied)) = (range, applied) else {
        panic!("model state poisoned");
    };
    let range_at = applied.iter().position(|&sequence| sequence == range);
    for (at, &sequence) in applied.iter().enumerate() {
        assert!(
            sequence <= range || range_at.is_some_and(|range_at| range_at < at),
            "sequence {sequence} applied ahead of range {range}: {applied:?}"
        );
    }
}

#[test]
fn a_flag_raised_before_the_draw_holds_later_sequences() {
    shuttle::check_dfs(
        || publications_stay_behind_the_range(Raise::BeforeDraw),
        Some(DFS_ITERATIONS),
    );
}

/// The injected order: the publication runs between the draw and the raise,
/// reads the flag lowered and applies ahead of the range.
#[test]
#[should_panic(expected = "applied ahead of range")]
fn a_flag_raised_after_the_draw_is_detected() {
    shuttle::check_dfs(
        || publications_stay_behind_the_range(Raise::AfterDraw),
        Some(DFS_ITERATIONS),
    );
}
