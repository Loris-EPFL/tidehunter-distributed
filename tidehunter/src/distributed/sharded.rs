//! Placement of the counters that many read threads write: each thread adds to
//! its own cache line, and a reader sums the lines.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use tidehunter_sync_core::read::CacheLine;

/// Shards per counter. More threads than this share lines in turn.
pub(crate) const SHARDS: usize = 64;

/// This thread's shard, assigned on first use, so that threads which start
/// together write different lines.
pub(crate) fn home_shard() -> usize {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    thread_local! {
        // Relaxed: the value only spreads threads over shards.
        static HOME: usize = NEXT.fetch_add(1, Ordering::Relaxed) % SHARDS;
    }
    HOME.with(|home| *home)
}

/// A statistic: added to on the read path, summed when read. No ordering with
/// other memory.
pub(crate) struct ShardedCounter {
    shards: [CacheLine<AtomicU64>; SHARDS],
}

impl Default for ShardedCounter {
    fn default() -> Self {
        Self {
            shards: std::array::from_fn(|_| CacheLine(AtomicU64::new(0))),
        }
    }
}

impl ShardedCounter {
    /// Add `value` on the calling thread's line.
    pub(crate) fn add(&self, value: u64) {
        self.add_at(home_shard(), value);
    }

    /// Add `value` on the line of `shard`, for a caller that owns a ring slot.
    pub(crate) fn add_at(&self, shard: usize, value: u64) {
        // Relaxed: a statistic publishes nothing.
        self.shards[shard % SHARDS].fetch_add(value, Ordering::Relaxed);
    }

    pub(crate) fn sum(&self) -> u64 {
        self.shards
            .iter()
            .map(|shard| shard.load(Ordering::Relaxed))
            .fold(0, u64::wrapping_add)
    }
}
