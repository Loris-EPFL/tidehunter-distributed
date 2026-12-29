//! Per-thread placement for counters that every operation records.

use std::cell::Cell;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use tidehunter_sync_core::CacheLine;

/// Shards of a [`ShardedCounter`] and of other per-thread placement. One shard
/// per core is the useful bound; more only lengthens the sum.
pub(crate) const SHARDS: usize = 16;

thread_local! {
    /// This thread's counter shard, assigned once. More threads than shards
    /// only means two threads share a line again, never a wrong count.
    static SHARD: Cell<usize> = Cell::new(next_shard());
}

fn next_shard() -> usize {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    // Relaxed: the assignment is a placement hint; the count is exact either
    // way because every shard admits the same increment.
    NEXT.fetch_add(1, Ordering::Relaxed) % SHARDS
}

/// This thread's shard, below [`SHARDS`].
pub(crate) fn shard() -> usize {
    SHARD.with(Cell::get)
}

/// A counter for events that every operation records: a write goes to the
/// calling thread's own cache line, a read sums the lines. The orderings are
/// the caller's, per shard, as on an `AtomicU64`; the sum is not a snapshot of
/// one instant. Public, with `load`, because the Sui adapter exposes read
/// counters of this type.
pub struct ShardedCounter([CacheLine<AtomicU64>; SHARDS]);

impl ShardedCounter {
    pub(crate) const fn new() -> Self {
        Self([const { CacheLine(AtomicU64::new(0)) }; SHARDS])
    }

    /// Adds to the calling thread's shard and returns what that shard held.
    pub(crate) fn fetch_add(&self, value: u64, order: Ordering) -> u64 {
        self.0[shard()].fetch_add(value, order)
    }

    /// Takes back what the calling thread added with [`Self::fetch_add`].
    pub(crate) fn fetch_sub(&self, value: u64, order: Ordering) {
        self.0[shard()].fetch_sub(value, order);
    }

    pub fn load(&self, order: Ordering) -> u64 {
        self.0
            .iter()
            .fold(0, |sum, shard| sum.wrapping_add(shard.load(order)))
    }
}
