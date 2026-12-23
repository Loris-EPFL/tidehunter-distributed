//! Work owed across threads: one thread starts an item, another finishes it.
//!
//! The publisher hands a batch from the thread that harvested its receipt to the
//! thread of its caller, and a stop waits until no such handoff is owed.
//!
//! # Protocol
//!
//! Each shard holds a count of starts and one of finishes; both only rise, and a
//! thread adds to its own shard, so two threads on different shards share no
//! line. A finish happens after its start: the user orders the two (the
//! publisher by the batch's slot lock). [`Owed::count`] sums the finishes first
//! and the starts after. A finish it counted was read with `Acquire` from the
//! `Release` increment, so the later sum includes that item's start. A count of
//! zero therefore means that every item whose start happens before the call is
//! finished.
//!
//! One up-and-down count per shard would not give this: a start and its finish
//! are on different shards, and a reader can count the finish of one item and
//! miss its start while another item is owed.

use crate::CacheLine;
use crate::sync::{AtomicU64, Ordering};

#[derive(Debug)]
struct Shard {
    started: AtomicU64,
    finished: AtomicU64,
}

/// A sharded count of the items started and not yet finished.
#[derive(Debug)]
pub struct Owed {
    shards: Box<[CacheLine<Shard>]>,
}

impl Owed {
    /// Nothing owed; at least one shard.
    #[must_use]
    pub fn new(shards: usize) -> Self {
        Self {
            shards: (0..shards.max(1))
                .map(|_| {
                    CacheLine(Shard {
                        started: AtomicU64::new(0),
                        finished: AtomicU64::new(0),
                    })
                })
                .collect(),
        }
    }

    fn shard(&self, shard: usize) -> &Shard {
        &self.shards[shard % self.shards.len()]
    }

    /// Records one started item on `shard`.
    pub fn start(&self, shard: usize) {
        // Relaxed: the release with which the caller hands the item on (a
        // lock, or a count of its own) publishes this increment to the
        // finisher and to a reader that waits for that release.
        self.shard(shard).started.fetch_add(1, Ordering::Relaxed);
    }

    /// Records one finished item on `shard`. The caller's thread must have
    /// seen the item's start.
    pub fn finish(&self, shard: usize) {
        // Release: pairs with the Acquire in `count`, so a reader that counts
        // this finish also counts the start, which happens before it.
        self.finish_with(shard, Ordering::Release);
    }

    /// Model-only weakened finish: the negative control of the Loom model.
    #[cfg(all(test, feature = "loom"))]
    fn finish_relaxed(&self, shard: usize) {
        self.finish_with(shard, Ordering::Relaxed);
    }

    fn finish_with(&self, shard: usize, order: Ordering) {
        self.shard(shard).finished.fetch_add(1, order);
    }

    /// The items owed. Zero: every item started before this call is finished.
    /// Above zero it is not a snapshot of one instant.
    #[must_use]
    pub fn count(&self) -> u64 {
        // The finishes first: see the module comment.
        let finished = self.finished();
        self.started().wrapping_sub(finished)
    }

    fn finished(&self) -> u64 {
        self.shards.iter().fold(0, |sum, shard| {
            // Acquire: pairs with `finish`.
            sum.wrapping_add(shard.finished.load(Ordering::Acquire))
        })
    }

    fn started(&self) -> u64 {
        self.shards.iter().fold(0, |sum, shard| {
            // Relaxed: the Acquire of `finished` (and of the caller) orders the
            // starts this sum must see before these loads.
            sum.wrapping_add(shard.started.load(Ordering::Relaxed))
        })
    }

    /// Model-only reversed sums: the negative control of the shuttle model.
    #[cfg(all(test, feature = "shuttle"))]
    fn count_starts_first(&self) -> u64 {
        let started = self.started();
        started.wrapping_sub(self.finished())
    }
}

#[cfg(all(test, feature = "loom"))]
mod loom_tests;
#[cfg(all(test, feature = "shuttle"))]
mod model_tests;
#[cfg(all(test, not(any(feature = "shuttle", feature = "loom"))))]
mod tests;
