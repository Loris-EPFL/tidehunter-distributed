//! Cache access that only tests use.
use super::*;

impl CacheTable {
    pub(super) fn new(budget_bytes: usize) -> Self {
        Self::new_with_policy(budget_bytes, ReadCachePolicy::default())
    }

    pub(super) fn new_with_policy(budget_bytes: usize, policy: ReadCachePolicy) -> Self {
        Self::with_counters(budget_bytes, policy, Arc::new(ShardCounters::new()))
    }

    pub(super) fn stats(&self) -> ReadCacheStats {
        self.counters
            .snapshot(self.budget_bytes, self.metadata_bytes)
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
            rejected => {
                self.counters.record_rejection(&rejected);
                false
            }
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
        for counter in [
            &self.hits,
            &self.misses,
            &self.inserts,
            &self.evictions,
            &self.rejected_oversize,
            &self.bypass_disabled,
            &self.bypass_admission,
            &self.bypass_eviction_limit,
            &self.admitted_bytes,
            &self.served_bytes,
        ] {
            // Relaxed (all stores here): statistics only, nothing is read
            // through them; the table is replaced under the shard lock.
            counter.store(0, Ordering::Relaxed);
        }
        self.resident_bytes.store(0, Ordering::Relaxed);
        self.entries.store(0, Ordering::Relaxed);
        for keyspace in self.per_keyspace.iter() {
            for counter in [
                &keyspace.hits,
                &keyspace.misses,
                &keyspace.inserts,
                &keyspace.evictions,
            ] {
                counter.store(0, Ordering::Relaxed);
            }
        }
    }
}
