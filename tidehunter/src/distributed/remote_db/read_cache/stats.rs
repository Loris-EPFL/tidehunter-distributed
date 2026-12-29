//! The counters of a shard and the statistics summed from them.

use super::*;

/// Bounded counters indexed by the stable one-byte native keyspace id.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct PerKeyspaceReadCacheStats {
    pub hits: u64,
    pub misses: u64,
    pub inserts: u64,
    pub evictions: u64,
}

pub const KEYSPACE_COUNTER_COUNT: usize = u8::MAX as usize + 1;

/// Counters are cumulative for this open authority. Byte figures describe
/// fixed arrays, detached byte-owner metadata and live Entry charges under the
/// module's allocator model. Other allocator rounding and application-held
/// clones are excluded. `metadata_bytes` counts only the fixed arrays.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ReadCacheStats {
    pub hits: u64,
    pub misses: u64,
    pub inserts: u64,
    pub evictions: u64,
    pub rejected_oversize: u64,
    pub bypass_disabled: u64,
    pub bypass_admission: u64,
    pub bypass_eviction_limit: u64,
    /// Charged detached payload bytes admitted/served, including owner metadata;
    /// not current caller ownership.
    pub admitted_bytes: u64,
    pub served_bytes: u64,
    pub retained_bytes: usize,
    pub metadata_bytes: usize,
    /// Fixed instrumentation arrays (one 8 KiB array per shard); outside
    /// retained-cache accounting.
    pub per_keyspace_counters_bytes: usize,
    pub entries: usize,
    pub budget_bytes: usize,
}

impl ReadCacheStats {
    pub(super) fn accumulate(&mut self, other: &Self) {
        self.hits += other.hits;
        self.misses += other.misses;
        self.inserts += other.inserts;
        self.evictions += other.evictions;
        self.rejected_oversize += other.rejected_oversize;
        self.bypass_disabled += other.bypass_disabled;
        self.bypass_admission += other.bypass_admission;
        self.bypass_eviction_limit += other.bypass_eviction_limit;
        self.admitted_bytes += other.admitted_bytes;
        self.served_bytes += other.served_bytes;
        self.retained_bytes += other.retained_bytes;
        self.metadata_bytes += other.metadata_bytes;
        self.per_keyspace_counters_bytes += other.per_keyspace_counters_bytes;
        self.entries += other.entries;
    }
}

#[derive(Default)]
pub(super) struct KeyspaceCounters {
    pub(super) hits: AtomicU64,
    pub(super) misses: AtomicU64,
    pub(super) inserts: AtomicU64,
    pub(super) evictions: AtomicU64,
}

/// Counters of one shard, outside the table mutex and in their own cache line.
///
/// Every update is `Relaxed`: the values are independent statistics and
/// publish no other data. Writers are the table's mutex holder, or, for a
/// disabled cache, any thread.
#[repr(align(64))]
pub(super) struct ShardCounters {
    pub(super) hits: AtomicU64,
    pub(super) misses: AtomicU64,
    pub(super) inserts: AtomicU64,
    pub(super) evictions: AtomicU64,
    pub(super) rejected_oversize: AtomicU64,
    pub(super) bypass_disabled: AtomicU64,
    pub(super) bypass_admission: AtomicU64,
    pub(super) bypass_eviction_limit: AtomicU64,
    pub(super) admitted_bytes: AtomicU64,
    pub(super) served_bytes: AtomicU64,
    pub(super) resident_bytes: AtomicUsize,
    pub(super) entries: AtomicUsize,
    pub(super) per_keyspace: Box<[KeyspaceCounters]>,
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
            inserts: AtomicU64::default(),
            evictions: AtomicU64::default(),
            rejected_oversize: AtomicU64::default(),
            bypass_disabled: AtomicU64::default(),
            bypass_admission: AtomicU64::default(),
            bypass_eviction_limit: AtomicU64::default(),
            admitted_bytes: AtomicU64::default(),
            served_bytes: AtomicU64::default(),
            resident_bytes: AtomicUsize::default(),
            entries: AtomicUsize::default(),
            per_keyspace: (0..KEYSPACE_COUNTER_COUNT)
                .map(|_| KeyspaceCounters::default())
                .collect(),
        }
    }

    pub(super) fn keyspace(&self, keyspace: u8) -> &KeyspaceCounters {
        &self.per_keyspace[usize::from(keyspace)]
    }

    pub(super) fn record_hit(&self, keyspace: u8, payload_bytes: usize) {
        bump(&self.hits);
        self.served_bytes
            .fetch_add(payload_bytes as u64, Ordering::Relaxed);
        bump(&self.keyspace(keyspace).hits);
    }

    pub(super) fn record_miss(&self, keyspace: u8) {
        bump(&self.misses);
        bump(&self.keyspace(keyspace).misses);
    }

    /// Counts an insertion that never reaches a table. Needs no lock.
    pub(super) fn record_rejection(&self, preparation: &InsertPreparation) {
        match preparation {
            InsertPreparation::Prepared(_) => {}
            InsertPreparation::Disabled => bump(&self.bypass_disabled),
            InsertPreparation::Oversize => bump(&self.rejected_oversize),
        }
    }

    pub(super) fn snapshot(&self, budget_bytes: usize, metadata_bytes: usize) -> ReadCacheStats {
        ReadCacheStats {
            hits: load(&self.hits),
            misses: load(&self.misses),
            inserts: load(&self.inserts),
            evictions: load(&self.evictions),
            rejected_oversize: load(&self.rejected_oversize),
            bypass_disabled: load(&self.bypass_disabled),
            bypass_admission: load(&self.bypass_admission),
            bypass_eviction_limit: load(&self.bypass_eviction_limit),
            admitted_bytes: load(&self.admitted_bytes),
            served_bytes: load(&self.served_bytes),
            retained_bytes: metadata_bytes + self.resident_bytes.load(Ordering::Relaxed),
            metadata_bytes,
            per_keyspace_counters_bytes: self.per_keyspace.len() * size_of::<KeyspaceCounters>(),
            entries: self.entries.load(Ordering::Relaxed),
            budget_bytes,
        }
    }

    pub(super) fn add_per_keyspace(
        &self,
        total: &mut [PerKeyspaceReadCacheStats; KEYSPACE_COUNTER_COUNT],
    ) {
        for (sum, keyspace) in total.iter_mut().zip(self.per_keyspace.iter()) {
            sum.hits += load(&keyspace.hits);
            sum.misses += load(&keyspace.misses);
            sum.inserts += load(&keyspace.inserts);
            sum.evictions += load(&keyspace.evictions);
        }
    }
}
