//! The single-batch commit flag shared by pending-table promotion.
//!
//! One `CommitFlag` is cloned into every staged update of a batch. A single
//! `SeqCst` transition at [`CommitFlag::commit`] makes the whole batch
//! visible; a reader that promotes a cell loads the state under the row lock
//! and applies only committed updates.

use crate::sync::{Arc, AtomicBool, AtomicUsize, Mutex, Ordering, PoisonError};
use std::collections::VecDeque;

const PENDING: usize = 0;
const COMMITTED: usize = 1;
const REVERTED: usize = 2;

/// State of one batch's commit flag.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CommitState {
    /// Staged, not committed; readers must keep the update pending.
    Pending,
    /// Committed; readers must apply the update.
    Committed,
    /// Dropped without commit; readers must discard the update.
    Reverted,
}

/// Shared commit flag cloned into every pending update of one batch.
#[derive(Clone)]
pub struct CommitFlag {
    status: Arc<AtomicUsize>,
}

impl Default for CommitFlag {
    fn default() -> Self {
        Self {
            status: Arc::new(AtomicUsize::new(PENDING)),
        }
    }
}

impl CommitFlag {
    /// Reads the current state.
    ///
    /// The load and the two stores below are `SeqCst`, as in the single-node
    /// pending table. The staged updates are published by the row lock, so the
    /// flag does not need the total order; it is kept because each batch
    /// writes it once and nothing here is hot enough to argue a weaker one.
    ///
    /// # Panics
    /// Panics if the flag holds an invalid raw state, which indicates a
    /// broken protocol invariant rather than a recoverable condition.
    #[must_use]
    pub fn state(&self) -> CommitState {
        match self.status.load(Ordering::SeqCst) {
            PENDING => CommitState::Pending,
            COMMITTED => CommitState::Committed,
            raw => {
                assert_eq!(raw, REVERTED, "invalid transaction status");
                CommitState::Reverted
            }
        }
    }

    /// Makes every update carrying this flag visible, in one `SeqCst` store.
    pub fn commit(&self) {
        self.status.store(COMMITTED, Ordering::SeqCst);
    }

    /// Marks every update carrying this flag discarded, in one `SeqCst` store.
    pub fn revert(&self) {
        self.status.store(REVERTED, Ordering::SeqCst);
    }
}

/// Per-`(keyspace, mutex)` dirty flag for the promotion handoff.
pub struct DirtyFlag {
    dirty: AtomicBool,
}

impl Default for DirtyFlag {
    fn default() -> Self {
        Self::new()
    }
}

impl DirtyFlag {
    /// A fresh flag.
    #[must_use]
    pub fn new() -> Self {
        Self {
            dirty: AtomicBool::new(false),
        }
    }

    /// Sets the flag; returns `true` only when this call changed it from false
    /// to true (so the caller must enqueue the shard).
    ///
    /// A producer that finds the flag already true performs an RMW on it with
    /// `Release`; the promotion thread's [`Self::take`] is an `Acquire` RMW
    /// (`swap(false, Acquire)`). The two operations form a release sequence on
    /// the one atomic: every producer's `Release` RMW before the consumer's
    /// `Acquire` read is synchronized-with by that read, so the consumer sees
    /// every producer's commit before promoting. The flag is never a plain
    /// store, which would break the chain.
    pub fn mark(&self) -> bool {
        // Release: publishes the producer's committed staging before the
        // promotion thread's Acquire take.
        self.mark_with(Ordering::Release)
    }

    fn mark_with(&self, order: Ordering) -> bool {
        !self.dirty.swap(true, order)
    }

    /// Clears the flag; returns `true` when it was set and the shard must be
    /// promoted. Acquire pairs with every producer's Release RMW chain.
    pub fn take(&self) -> bool {
        self.dirty.swap(false, Ordering::Acquire)
    }
}

/// Bounded FIFO of dirty hand-offs for one promotion shard.
///
/// A push into an empty queue returns `true` and the caller wakes the thread;
/// a push into a non-empty queue returns `false` because a wake or an active
/// drain already covers the new entry. The queue must be drained before the
/// consumer clears flags, and the caller must not hold a row lock while it
/// takes the queue lock: producers push after releasing the row lock and the
/// promotion thread drains the queue before taking any row lock.
pub struct DirtyQueue<T> {
    entries: Mutex<VecDeque<T>>,
    capacity: usize,
}

impl<T> DirtyQueue<T> {
    /// Creates an empty queue bounded by `capacity` entries (one per dirty
    /// `(keyspace, mutex)` flag).
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        Self {
            entries: Mutex::new(VecDeque::new()),
            capacity,
        }
    }

    /// Pushes `entry`; returns `true` when the queue was empty before the push
    /// (the caller must wake the promotion thread).
    ///
    /// # Panics
    /// Panics if the queue already holds `capacity` entries: the flag dedup
    /// guarantees at most one queued entry per flag, so this is a broken
    /// protocol invariant, not a recoverable overload.
    pub fn push(&self, entry: T) -> bool {
        let mut entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        assert!(
            entries.len() < self.capacity,
            "dirty queue exceeded its one-entry-per-flag bound"
        );
        let was_empty = entries.is_empty();
        entries.push_back(entry);
        was_empty
    }

    /// Moves every queued entry into `out` and empties the queue. The caller
    /// owns `out` and may reuse it across calls.
    pub fn drain_into(&self, out: &mut Vec<T>) {
        let mut entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        out.extend(entries.drain(..));
    }

    /// Current depth, for tests and evidence.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    /// True when the queue holds no entries.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[cfg(all(test, feature = "loom"))]
mod loom_tests;
#[cfg(all(test, feature = "shuttle"))]
mod model_tests;
