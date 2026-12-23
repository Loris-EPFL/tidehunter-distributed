//! Shuttle models of the owed-work count.
//!
//! `shuttle` runs every atomic as `SeqCst`, so the models check the order of the
//! two sums, not the `Release`/`Acquire` pairing (the unit test runs under Miri
//! for that). The injected bug is the order: the starts summed before the
//! finishes.

use super::Owed;
use shuttle::sync::Arc;
use shuttle::thread;

/// Exhaustive bound; the two-thread state is tiny.
const DFS_ITERATIONS: usize = 10_000;

/// One item is owed while another thread starts and finishes a second one.
fn a_held_item_stays_counted(count: fn(&Owed) -> u64) {
    let owed = Arc::new(Owed::new(2));
    owed.start(0);
    let other = {
        let owed = Arc::clone(&owed);
        thread::spawn(move || {
            owed.start(1);
            owed.finish(1);
        })
    };
    assert!(count(&owed) >= 1, "the held item was counted away");
    // A panic of the other thread is its own model failure; shuttle reports it.
    let _ = other.join();
}

#[test]
fn finishes_summed_first_keep_a_held_item() {
    shuttle::check_dfs(
        || a_held_item_stays_counted(Owed::count),
        Some(DFS_ITERATIONS),
    );
}

#[test]
#[should_panic(expected = "the held item was counted away")]
fn starts_summed_first_are_detected() {
    shuttle::check_dfs(
        || a_held_item_stays_counted(Owed::count_starts_first),
        Some(DFS_ITERATIONS),
    );
}
