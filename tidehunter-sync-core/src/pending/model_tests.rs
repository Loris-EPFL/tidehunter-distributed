//! Shuttle models of the batch commit flag and the dirty-flag/queue handoff.
//!
//! `shuttle` runs every atomic as `SeqCst` (`shuttle-std 0.1.5`), so these
//! models test protocol order and the visibility invariant, not the
//! `Release`/`Acquire` strengthening itself. The injected bug marks a shard
//! dirty before its payload is committed; an early promotion consumes the
//! flag and the post-commit payload is never promoted.

use super::{CommitFlag, CommitState, DirtyFlag, DirtyQueue};
use crate::sync::{Mutex, MutexGuard, PoisonError, sync_channel};
use shuttle::sync::Arc;
use shuttle::thread;

const CI_ITERATIONS: usize = 100;
const DFS_ITERATIONS: usize = 2_000;
const SEED_COMMIT: u64 = 0x5eed_0021;
const SEED_DIRTY: u64 = 0x5eed_0022;

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn join<T>(handle: shuttle::thread::JoinHandle<T>) -> T {
    match handle.join() {
        Ok(value) => value,
        Err(payload) => std::panic::resume_unwind(payload),
    }
}

#[derive(Default)]
struct Cell {
    visible: [bool; 2],
}

/// Stages a batch's two members under the row lock, then commits the shared
/// flag. A reader promotes any committed member; it must never see one member
/// of the batch without the other.
fn batch_visibility() {
    let cell = Arc::new(Mutex::new(Cell::default()));
    let flag = Arc::new(CommitFlag::default());
    let staged = Arc::new(Mutex::new(Vec::<(CommitFlag, usize, u8)>::new()));

    let writer = {
        let flag = Arc::clone(&flag);
        let staged = Arc::clone(&staged);
        thread::spawn(move || {
            {
                let mut updates = lock(&staged);
                updates.push(((*flag).clone(), 0, 11));
                updates.push(((*flag).clone(), 1, 12));
            }
            flag.commit();
            let _ = lock(&staged).len();
        })
    };
    let reader = {
        let cell = Arc::clone(&cell);
        let staged = Arc::clone(&staged);
        thread::spawn(move || {
            for _ in 0..3 {
                {
                    let mut updates = lock(&staged);
                    let state = updates
                        .first()
                        .map_or(CommitState::Pending, |(flag, _, _)| flag.state());
                    let mut keep = Vec::new();
                    for (flag, key, value) in updates.drain(..) {
                        match state {
                            CommitState::Pending => keep.push((flag, key, value)),
                            CommitState::Committed => {
                                lock(&cell).visible[key] = value == 11 || value == 12;
                            }
                            CommitState::Reverted => {}
                        }
                    }
                    *updates = keep;
                }
                let seen = lock(&cell).visible;
                assert!(
                    seen == [false, false] || seen == [true, true],
                    "reader observed one member of an uncommitted batch: {seen:?}"
                );
            }
        })
    };
    join(writer);
    join(reader);
}

#[test]
fn committed_batch_is_visible_whole_or_not_at_all() {
    shuttle::check_random_with_seed(batch_visibility, SEED_COMMIT, CI_ITERATIONS);
    shuttle::check_dfs(batch_visibility, Some(DFS_ITERATIONS));
}

/// The production handoff: payload staged and committed before the dirty mark;
/// two producers share a flag; the queue entry is pushed only on the
/// false-to-true mark; the consumer drains the queue and takes the flag with
/// an Acquire RMW. With the post-commit mark, every committed payload reaches
/// `visible`.
fn dirty_handoff(early_mark: bool) {
    let row = Arc::new(Mutex::new(([false; 2], [false; 2])));
    let dirty = Arc::new(DirtyFlag::new());
    let queue = Arc::new(DirtyQueue::<usize>::new(4));
    let (marked_tx, marked_rx) = sync_channel::<usize>(1);
    let mut promoted_txs = Vec::new();
    let mut producers = Vec::new();
    for index in 0..2 {
        let (promoted_tx, promoted_rx) = sync_channel::<usize>(1);
        promoted_txs.push(promoted_tx);
        let row = Arc::clone(&row);
        let dirty = Arc::clone(&dirty);
        let queue = Arc::clone(&queue);
        let marked_tx = marked_tx.clone();
        producers.push(thread::spawn(move || {
            if early_mark {
                if dirty.mark() {
                    queue.push(index);
                }
                assert!(marked_tx.send(index).is_ok(), "marked channel closed");
                let _ = promoted_rx.recv();
                lock(&row).0[index] = true;
            } else {
                lock(&row).0[index] = true;
                if dirty.mark() {
                    queue.push(index);
                }
                assert!(marked_tx.send(index).is_ok(), "marked channel closed");
                let _ = promoted_rx.recv();
            }
        }));
    }
    drop(marked_tx);
    let consumer = {
        let row = Arc::clone(&row);
        let dirty = Arc::clone(&dirty);
        let queue = Arc::clone(&queue);
        thread::spawn(move || {
            for _ in 0..2 {
                let index = match marked_rx.recv() {
                    Ok(index) => index,
                    Err(error) => panic!("marked recv failed: {error:?}"),
                };
                let mut entries = Vec::new();
                queue.drain_into(&mut entries);
                if dirty.take() {
                    let mut state = lock(&row);
                    for i in 0..2 {
                        if state.0[i] {
                            state.1[i] = true;
                        }
                    }
                }
                let _ = promoted_txs[index].send(index);
            }
        })
    };
    for producer in producers {
        join(producer);
    }
    join(consumer);
    // A final drain covers an entry pushed after the consumer's last take.
    let mut entries = Vec::new();
    queue.drain_into(&mut entries);
    if dirty.take() {
        let mut state = lock(&row);
        for i in 0..2 {
            if state.0[i] {
                state.1[i] = true;
            }
        }
    }
    let state = lock(&row);
    assert!(
        state.1 == [true, true],
        "a committed payload was not promoted after the dirty handoff: mut={early_mark} visible={:?}",
        state.1
    );
}

#[test]
fn dirty_handoff_reaches_promotion() {
    shuttle::check_random_with_seed(|| dirty_handoff(false), SEED_DIRTY, CI_ITERATIONS);
    shuttle::check_dfs(|| dirty_handoff(false), Some(DFS_ITERATIONS));
}

/// The injected bug marks dirty before the payload is committed; the consumer
/// can consume the flag and the later payload never becomes visible.
#[test]
#[should_panic(expected = "a committed payload was not promoted")]
fn pre_commit_dirty_mark_bug_is_detected() {
    shuttle::check_dfs(|| dirty_handoff(true), Some(DFS_ITERATIONS));
}
