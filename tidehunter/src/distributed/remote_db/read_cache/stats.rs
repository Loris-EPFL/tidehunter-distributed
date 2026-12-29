//! The counters of a shard and the statistics summed from them.

use super::*;

/// Bounded counters indexed by the stable one-byte native keyspace id.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct PerKeyspaceReadCacheStats {
    pub hits: u64,
    pub misses: u64,
}

pub const KEYSPACE_COUNTER_COUNT: usize = u8::MAX as usize + 1;

/// Counters are cumulative for this open authority.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ReadCacheStats {
    pub hits: u64,
    pub misses: u64,
    /// The fixed arrays, detached byte-owner metadata and live Entry charges
    /// under the module's allocator model. Other allocator rounding and
    /// application-held clones are excluded.
    pub retained_bytes: usize,
}

impl ReadCacheStats {
    pub(super) fn accumulate(&mut self, other: &Self) {
        self.hits += other.hits;
        self.misses += other.misses;
        self.retained_bytes += other.retained_bytes;
    }
}

#[derive(Default)]
pub(super) struct KeyspaceCounters {
    pub(super) hits: AtomicU64,
    pub(super) misses: AtomicU64,
}

/// What admission decided, for the tests of the admission rules.
#[cfg(test)]
#[derive(Default)]
pub(super) struct Decisions {
    pub(super) inserts: AtomicU64,
    pub(super) evictions: AtomicU64,
    pub(super) rejected_oversize: AtomicU64,
    pub(super) bypass_admission: AtomicU64,
    pub(super) bypass_eviction_limit: AtomicU64,
}

/// Counters of one shard, outside the table mutex and in their own cache line.
///
/// Every update is `Relaxed`: the values are independent statistics and
/// publish no other data. Writers are the table's mutex holder.
#[repr(align(64))]
pub(super) struct ShardCounters {
    pub(super) hits: AtomicU64,
    pub(super) misses: AtomicU64,
    pub(super) resident_bytes: AtomicUsize,
    pub(super) per_keyspace: Box<[KeyspaceCounters]>,
    #[cfg(test)]
    pub(super) decisions: Decisions,
}

pub(super) fn bump(counter: &AtomicU64) {
    counter.fetch_add(1, Ordering::Relaxed);
}

pub(super) fn load(counter: &AtomicU64) -> u64 {
    counter.load(Ordering::Relaxed)
}

impl ShardCounters {
    pub(super) fn new() -> Self {
        Self {
            hits: AtomicU64::default(),
            misses: AtomicU64::default(),
            resident_bytes: AtomicUsize::default(),
            per_keyspace: (0..KEYSPACE_COUNTER_COUNT)
                .map(|_| KeyspaceCounters::default())
                .collect(),
            #[cfg(test)]
            decisions: Decisions::default(),
        }
    }

    pub(super) fn keyspace(&self, keyspace: u8) -> &KeyspaceCounters {
        &self.per_keyspace[usize::from(keyspace)]
    }

    pub(super) fn record_hit(&self, keyspace: u8) {
        bump(&self.hits);
        bump(&self.keyspace(keyspace).hits);
    }

    pub(super) fn record_miss(&self, keyspace: u8) {
        bump(&self.misses);
        bump(&self.keyspace(keyspace).misses);
    }

    pub(super) fn snapshot(&self, metadata_bytes: usize) -> ReadCacheStats {
        ReadCacheStats {
            hits: load(&self.hits),
            misses: load(&self.misses),
            retained_bytes: metadata_bytes + self.resident_bytes.load(Ordering::Relaxed),
        }
    }

    pub(super) fn add_per_keyspace(
        &self,
        total: &mut [PerKeyspaceReadCacheStats; KEYSPACE_COUNTER_COUNT],
    ) {
        for (sum, keyspace) in total.iter_mut().zip(self.per_keyspace.iter()) {
            sum.hits += load(&keyspace.hits);
            sum.misses += load(&keyspace.misses);
        }
    }
}
