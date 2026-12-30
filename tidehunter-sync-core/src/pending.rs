//! The dirty-flag and queue handoff to the pending-promotion thread of the
//! remote index.

use crate::sync::{AtomicBool, Mutex, Ordering, PoisonError};
use std::collections::VecDeque;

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
