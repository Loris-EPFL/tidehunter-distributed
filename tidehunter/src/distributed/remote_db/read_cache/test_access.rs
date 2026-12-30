//! Cache access that only tests use.
use super::*;
use stats::load;

impl CacheTable {
    pub(super) fn new(budget_bytes: usize) -> Self {
        Self::new_with_policy(budget_bytes, ReadCachePolicy::default())
    }

    pub(super) fn new_with_policy(budget_bytes: usize, policy: ReadCachePolicy) -> Self {
        Self::with_counters(budget_bytes, policy, Arc::new(ShardCounters::new()))
    }

    pub(super) fn probe(&self) -> CacheProbe {
        let mut probe = CacheProbe {
            metadata_bytes: self.metadata_bytes,
            budget_bytes: self.budget_bytes,
            entries: self.slots.iter().flatten().count(),
            ..CacheProbe::default()
        };
        probe.add(&self.counters, self.metadata_bytes);
        probe
    }

    pub(super) fn per_keyspace_stats(&self) -> [PerKeyspaceReadCacheStats; KEYSPACE_COUNTER_COUNT] {
        let mut total = [PerKeyspaceReadCacheStats::default(); KEYSPACE_COUNTER_COUNT];
        self.counters.add_per_keyspace(&mut total);
        total
    }

    pub(super) fn insert_verified(&mut self, key: CacheKey, value: &Bytes) -> bool {
        let prepared = Self::prepare_with(self.budget_bytes, key, value);
        self.insert_prepared(prepared)
    }

    pub(super) fn insert_prepared(&mut self, prepared: InsertPreparation) -> bool {
        match prepared {
            InsertPreparation::Prepared(entry) => self.insert(entry),
            InsertPreparation::Oversize => {
                bump(&self.counters.decisions.rejected_oversize);
                false
            }
            InsertPreparation::Disabled => false,
        }
    }

    pub(super) fn set_start_for_key(&self, key: &CacheKey) -> usize {
        self.set_start(self.fingerprint(key))
    }
}

impl ReadCache {
    /// `shards` must be a nonzero power of two; callers pass constants.
    pub(super) fn new_with_shards(
        budget_bytes: usize,
        policy: ReadCachePolicy,
        shards: usize,
    ) -> Self {
        assert!(shards.is_power_of_two(), "shard count is a power of two");
        Self::build(budget_bytes, policy, shards)
    }

    /// Takes each shard's lock in turn; never holds two.
    pub(in crate::distributed::remote_db) fn probe(&self) -> CacheProbe {
        let mut probe = CacheProbe {
            budget_bytes: self.shard_budget_bytes * self.shards.len(),
            ..CacheProbe::default()
        };
        for shard in self.shards.iter() {
            let entries = shard.table.lock().slots.iter().flatten().count();
            probe.entries += entries;
            probe.metadata_bytes += self.shard_metadata_bytes;
            probe.add(&shard.counters, self.shard_metadata_bytes);
        }
        probe
    }

    /// False when the budget holds no table slot. A disabled cache takes no lock.
    pub(in crate::distributed::remote_db) fn is_enabled(&self) -> bool {
        self.enabled
    }

    pub(super) fn insert_verified(&self, key: CacheKey, value: &Bytes) -> bool {
        self.insert_prepared(self.prepare(key.identity, key.keyspace, value))
    }

    /// Drop every entry and reset every counter, keeping the policy. Locks each
    /// shard in turn and never holds two.
    pub(in crate::distributed::remote_db) fn clear(&self) {
        for shard in self.shards.iter() {
            let mut table = shard.lock();
            shard.counters.reset();
            let policy = table.policy;
            *table = CacheTable::with_counters(
                self.shard_budget_bytes,
                policy,
                Arc::clone(&shard.counters),
            );
        }
    }
}

impl ShardCounters {
    fn reset(&self) {
        let decisions = &self.decisions;
        for counter in [
            &self.hits,
            &self.misses,
            &decisions.inserts,
            &decisions.evictions,
            &decisions.rejected_oversize,
            &decisions.bypass_admission,
            &decisions.bypass_eviction_limit,
        ] {
            // Relaxed (all stores here): statistics only, nothing is read
            // through them; the table is replaced under the shard lock.
            counter.store(0, Ordering::Relaxed);
        }
        self.resident_bytes.store(0, Ordering::Relaxed);
        for keyspace in self.per_keyspace.iter() {
            for counter in [&keyspace.hits, &keyspace.misses] {
                counter.store(0, Ordering::Relaxed);
            }
        }
    }
}

/// What a test reads of the cache: the statistics, the occupancy and the
/// admission decisions that only test builds count.
#[derive(Clone, Copy, Debug, Default)]
pub(in crate::distributed::remote_db) struct CacheProbe {
    pub(in crate::distributed::remote_db) hits: u64,
    pub(in crate::distributed::remote_db) misses: u64,
    pub(in crate::distributed::remote_db) retained_bytes: usize,
    pub(in crate::distributed::remote_db) metadata_bytes: usize,
    pub(in crate::distributed::remote_db) budget_bytes: usize,
    pub(in crate::distributed::remote_db) entries: usize,
    pub(in crate::distributed::remote_db) inserts: u64,
    pub(in crate::distributed::remote_db) evictions: u64,
    pub(in crate::distributed::remote_db) rejected_oversize: u64,
    pub(in crate::distributed::remote_db) bypass_admission: u64,
    pub(in crate::distributed::remote_db) bypass_eviction_limit: u64,
}

impl CacheProbe {
    fn add(&mut self, counters: &ShardCounters, metadata_bytes: usize) {
        let stats = counters.snapshot(metadata_bytes);
        let decisions = &counters.decisions;
        self.hits += stats.hits;
        self.misses += stats.misses;
        self.retained_bytes += stats.retained_bytes;
        self.inserts += load(&decisions.inserts);
        self.evictions += load(&decisions.evictions);
        self.rejected_oversize += load(&decisions.rejected_oversize);
        self.bypass_admission += load(&decisions.bypass_admission);
        self.bypass_eviction_limit += load(&decisions.bypass_eviction_limit);
    }
}
