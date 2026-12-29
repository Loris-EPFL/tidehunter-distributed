//! Bounded cache of verified value members.
//!
//! The index is authoritative and yields the position of a read's newest write.
//! The cache key is that write's logical identity: the batch version and the
//! member's operation index, with the keyspace. The physical address is left
//! out on purpose: relocation moves a value without changing its version, and a
//! moved value must still hit. Keys are not retained either, the index has
//! them: an entry holds the value bytes alone.
//!
//! The read path verifies a member's CRC-32 and decodes it before it is
//! inserted. A hit says nothing about the health of a node or of its disk and
//! never counts as a durability acknowledgement. The cache belongs to one open
//! authority, starts empty, and cannot make an expired cut or a retired WAL file
//! reachable: the latch and the index cut decide which position a read resolves.
//!
//! # Concurrency
//!
//! The cache is `N` independent shards (a power of two, fixed at construction).
//! An identity routes to its shard by a stable hash of its version
//! ([`StableHasher`], never `RandomState`). A shard owns its CLOCK table,
//! admission history and byte budget (`budget / N`); no operation touches two
//! shards, so there is no lock order. Each table is behind its own mutex, held
//! for one bounded probe or insertion, with no I/O or callback inside. A vacant
//! slot allocates one small entry; replacement reuses it. Hits allocate nothing.
//!
//! An insertion takes the shard lock once: admission, placement and the copy of
//! a value up to [`COPY_UNDER_LOCK_BYTES`] happen in one hold. A larger value is
//! copied outside the lock, between an admission check and the insertion. The
//! entries of one batch in one shard share a hold, bounded by
//! [`COPY_UNDER_LOCK_BYTES`] copied and [`MAX_ENTRIES_UNDER_LOCK`] entries.
//!
//! Counters are per-shard relaxed atomics in their own cache line, outside the
//! mutex, summed on read. A disabled cache has no table and takes no lock.
//!
//! # Sizing
//!
//! A sharded cache keeps at least [`MIN_SHARD_BYTES`] per shard; budgets below
//! twice that use one shard, and a record above its shard's allowance is not
//! cached. The key spaces with a protected share
//! (`RemoteDatabaseConfig::read_cache_protected_percent`) keep that much of
//! the resident allowance.
//!
//! Every stored value is a copy in an exact-size allocation (`detach`), whatever
//! backs the caller's `Bytes`: a value that is a slice of an aligned read block
//! would otherwise pin the whole block. A refused fill copies nothing, except a
//! value above [`COPY_UNDER_LOCK_BYTES`] that the table admits and then cannot
//! place.
//!
//! An entry is charged its value bytes, the header of its byte owner, its
//! `Entry` and [`ENTRY_ALLOCATOR_BYTES`] of allocator overhead. This models the
//! retained memory; it is not an RSS bound. A shard of budget `b` has
//! `4 * floor(b / (FIXED_SLOT_BYTES + MIN_ENTRY_CHARGE) / 4)` slots, whose fixed
//! arrays take at most 8 % of `b`. A tiny budget has no slots. One eviction scan
//! takes at most [`MAX_EVICTION_STEPS`] steps.
//!
//! # Admission
//!
//! Admission adapts CacheLib's "reject first access point" history, but keeps a
//! first-touch entry on probation, so that a value is readable right after its
//! write. A reused entry beats a first-touch candidate, and repeated misses earn
//! admission. Second chance applies to exact identities; full equality decides a
//! hit, also when tags collide.
//! <https://github.com/CacheLib/CacheLib/blob/main/cachelib/allocator/NvmAdmissionPolicy.h>

use crate::distributed::shard_lock::StableHasher;
use crate::distributed::storage::LocalDbError;
use crate::distributed::types::MutationVersion;
use hooks::LockCount;
use minibytes::Bytes;
use parking_lot::{Mutex, MutexGuard};
use smallvec::SmallVec;
use std::collections::hash_map::RandomState;
use std::collections::{BTreeMap, BTreeSet};
use std::hash::{BuildHasher, Hash};
use std::mem::size_of;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

const WAYS: usize = 4;
// Bound insertion latency independently of configured capacity.
const MAX_EVICTION_STEPS: usize = 64;
// Bounds a shared hold also for members that copy nothing or very little.
const MAX_ENTRIES_UNDER_LOCK: usize = 64;
// Account for Entry allocator overhead without claiming a portable chunk size.
// This is a model, not an allocator or RSS guarantee.
const ENTRY_ALLOCATOR_BYTES: usize = 8;
const ENTRY_BYTES: usize = size_of::<Entry>() + ENTRY_ALLOCATOR_BYTES;
const FIXED_SLOT_BYTES: usize =
    size_of::<Option<Box<Entry>>>() + size_of::<u64>() + size_of::<AccessHistory>();
// This conservative sizing estimate includes 32 bytes and an extra byte-owner
// header, although entries retain only value bytes.
const COMPUTED_MIN_ENTRY_CHARGE: usize = ENTRY_BYTES + 32 + 64 + 2 * BYTE_OWNER_BYTES;
// The fixed slot arrays are metadata held outside the byte budget: they may
// not exceed 8 % of (metadata + charged bytes) even for the smallest record, so
// the charge of one entry is floored at the value that makes the ratio exactly
// 8 % (`FIXED * 92 / 8`, rounded up). Cost: very small entries hold fewer slots
// per byte of budget.
const BUDGET_MIN_ENTRY_CHARGE: usize = (FIXED_SLOT_BYTES * 92).div_ceil(8);
const MIN_ENTRY_CHARGE: usize = if COMPUTED_MIN_ENTRY_CHARGE > BUDGET_MIN_ENTRY_CHARGE {
    COMPUTED_MIN_ENTRY_CHARGE
} else {
    BUDGET_MIN_ENTRY_CHARGE
};
const _: () = assert!(FIXED_SLOT_BYTES * 100 <= (FIXED_SLOT_BYTES + MIN_ENTRY_CHARGE) * 8);
// `Bytes::from_owner(Box<[u8]>)` owns an Arc allocation containing a box header
// and its strong/weak counts, plus the exactly sized byte allocation itself.
const BYTE_OWNER_BYTES: usize = size_of::<Box<[u8]>>() + 2 * size_of::<usize>();
/// Most shards one cache uses. More shards than concurrent readers add only
/// per-shard memory (one counter block of about 8 KiB each).
const MAX_SHARDS: usize = 64;
/// Smallest budget of one shard when the cache has several. A record must fit
/// one shard, its metadata included.
const MIN_SHARD_BYTES: usize = 1024 * 1024;
/// Values up to this size are copied under the shard lock, so their insertion
/// takes it once; a larger value would lengthen the hold too much.
const COPY_UNDER_LOCK_BYTES: usize = 64 * 1024;
/// Counter stripes of a disabled cache. Striping keeps concurrent misses off
/// one cache line; there is no table behind any stripe.
const DISABLED_STRIPES: usize = 16;

/// A set of key space ids.
#[derive(Clone, Copy, Default)]
struct KeySpaceSet([u64; 4]);

impl KeySpaceSet {
    fn insert(&mut self, keyspace: u8) {
        let id = usize::from(keyspace);
        self.0[id / 64] |= 1u64 << (id % 64);
    }

    fn contains(&self, keyspace: u8) -> bool {
        let id = usize::from(keyspace);
        self.0[id / 64] & (1u64 << (id % 64)) != 0
    }
}

/// Per-open cache placement policy: the key space names of the configuration,
/// resolved once against the shape.
#[derive(Clone, Copy, Default)]
pub(super) struct ReadCachePolicy {
    /// The key spaces with a protected share. They use one reserve.
    protected: KeySpaceSet,
    /// Size of that reserve, in percent of the payload budget.
    protected_percent: u8,
    skip_post_publish_warming: KeySpaceSet,
}

impl ReadCachePolicy {
    /// The arguments are [`RemoteDatabaseConfig`]'s
    /// `read_cache_protected_percent` and `read_cache_no_warm_key_spaces`.
    ///
    /// # Errors
    /// A name that `shape` does not have, or shares that add up to more than
    /// 100 %.
    ///
    /// [`RemoteDatabaseConfig`]: super::RemoteDatabaseConfig
    pub(super) fn new(
        protected_percent: &BTreeMap<String, u8>,
        no_warm: &BTreeSet<String>,
        shape: &crate::key_shape::KeyShape,
    ) -> Result<Self, LocalDbError> {
        let invalid = |message: String| {
            LocalDbError::with_kind(std::io::ErrorKind::InvalidInput, message)
        };
        let id = |name: &str| {
            shape
                .iter_ks()
                .find(|keyspace| !keyspace.destroyed() && keyspace.name() == name)
                .map(|keyspace| keyspace.id().0)
                .ok_or_else(|| {
                    invalid(format!(
                        "a read cache setting names the unknown key space '{name}'"
                    ))
                })
        };
        let mut policy = Self::default();
        let mut percent = 0u32;
        for (name, &share) in protected_percent {
            let keyspace = id(name)?;
            if share != 0 {
                policy.protected.insert(keyspace);
                percent = percent.saturating_add(u32::from(share));
            }
        }
        for name in no_warm {
            policy.skip_post_publish_warming.insert(id(name)?);
        }
        policy.protected_percent = u8::try_from(percent)
            .ok()
            .filter(|&percent| percent <= 100)
            .ok_or_else(|| {
                invalid(format!(
                    "the protected read cache shares of the key spaces add up to {percent} %"
                ))
            })?;
        Ok(policy)
    }

    fn protects(&self, keyspace: u8) -> bool {
        self.protected.contains(keyspace)
    }

    fn skips_post_publish_warming(&self, keyspace: u8) -> bool {
        self.skip_post_publish_warming.contains(keyspace)
    }

    /// The bytes of `payload_budget` kept for the protected key spaces.
    fn protected_reserve(&self, payload_budget: usize) -> usize {
        // u128: the product cannot overflow.
        (payload_budget as u128 * u128::from(self.protected_percent) / 100) as usize
    }
}

/// A preparation bound to its shard. Insertion decides admission under that
/// shard's lock, whose table holds the key's history.
#[doc(hidden)]
pub struct ShardedPreparation {
    shard: usize,
    preparation: InsertPreparation,
}

impl ShardedPreparation {
    /// A preparation that carries no entry, for a disabled cache. No shard is
    /// read: `insert_prepared` refuses it before it looks at the index.
    fn disabled() -> Self {
        Self {
            shard: 0,
            preparation: InsertPreparation::Disabled,
        }
    }
}

/// One shard, a cache line apart from its neighbours.
#[repr(align(64))]
struct CacheShard {
    table: Mutex<CacheTable>,
    counters: Arc<ShardCounters>,
    /// Table locks taken through [`Self::lock`].
    locks: LockCount,
}

impl CacheShard {
    fn lock(&self) -> MutexGuard<'_, CacheTable> {
        self.locks.count();
        self.table.lock()
    }
}

/// The sharded cache. See the module documentation for the concurrency model.
#[doc(hidden)]
pub struct ReadCache {
    shards: Box<[CacheShard]>,
    mask: usize,
    shard_budget_bytes: usize,
    shard_metadata_bytes: usize,
    budget_bytes: usize,
    enabled: bool,
}

impl ReadCache {
    fn shard_count_for(budget_bytes: usize) -> usize {
        if CacheTable::metadata_bytes(budget_bytes) == 0 {
            return DISABLED_STRIPES;
        }
        let wanted = (budget_bytes / MIN_SHARD_BYTES).clamp(1, MAX_SHARDS);
        1 << wanted.ilog2()
    }

    /// Fixed table and history bytes for `budget_bytes`; zero when disabled.
    pub(super) fn metadata_bytes(budget_bytes: usize) -> usize {
        let shards = Self::shard_count_for(budget_bytes);
        shards * CacheTable::metadata_bytes(budget_bytes / shards)
    }

    pub fn new(budget_bytes: usize) -> Self {
        Self::new_with_policy(budget_bytes, ReadCachePolicy::default())
    }

    pub(super) fn new_with_policy(budget_bytes: usize, policy: ReadCachePolicy) -> Self {
        Self::build(budget_bytes, policy, Self::shard_count_for(budget_bytes))
    }

    fn build(budget_bytes: usize, policy: ReadCachePolicy, shards: usize) -> Self {
        let shard_budget_bytes = budget_bytes / shards;
        let shard_metadata_bytes = CacheTable::metadata_bytes(shard_budget_bytes);
        let shards_vec: Box<[CacheShard]> = (0..shards)
            .map(|_| {
                let counters = Arc::new(ShardCounters::new());
                CacheShard {
                    table: Mutex::new(CacheTable::with_counters(
                        shard_budget_bytes,
                        policy,
                        Arc::clone(&counters),
                    )),
                    counters,
                    locks: Default::default(),
                }
            })
            .collect();
        Self {
            shards: shards_vec,
            mask: shards - 1,
            shard_budget_bytes,
            shard_metadata_bytes,
            budget_bytes,
            enabled: shard_metadata_bytes != 0,
        }
    }

    /// Stable routing: logical identity. Independent of the per-table
    /// placement hash, which keeps its own random seed.
    fn route(&self, identity: MutationVersion) -> usize {
        let hash = StableHasher::new()
            .bytes(&identity.batch.epoch.to_le_bytes())
            .bytes(&identity.batch.sequence.to_le_bytes())
            .bytes(&identity.operation_index.to_le_bytes())
            .finish();
        (hash as usize) & self.mask
    }

    /// Value bytes for `identity`, or `None` when it is not resident.
    ///
    /// A disabled cache returns before it hashes the identity, picks a shard
    /// or touches a counter: it serves nothing, so it records nothing.
    pub fn get(&self, identity: MutationVersion, keyspace: u8) -> Option<Bytes> {
        if !self.enabled {
            return None;
        }
        let key = CacheKey { identity, keyspace };
        self.shards[self.route(identity)].lock().get(&key)
    }

    /// Prepare a fill with the value bytes the read path just verified. Takes
    /// no lock and copies nothing; [`Self::insert_prepared`] decides.
    ///
    /// The cache retains only the value; a tombstone or a missing member is
    /// never inserted, so `None` never needs an entry of its own.
    pub fn prepare(
        &self,
        identity: MutationVersion,
        keyspace: u8,
        value: &Bytes,
    ) -> ShardedPreparation {
        if !self.enabled {
            return ShardedPreparation::disabled();
        }
        let key = CacheKey { identity, keyspace };
        let shard = self.route(identity);
        let preparation = CacheTable::prepare_with(self.shard_budget_bytes, key, value);
        ShardedPreparation { shard, preparation }
    }

    /// Warm the cache from a published put, exactly as native's
    /// `DecompressCache` fills after a write. Shape checks are unnecessary: the
    /// caller hands the bytes it just published and verified.
    pub(super) fn prepare_post_publish(
        &self,
        identity: MutationVersion,
        keyspace: u8,
        value: &Bytes,
    ) -> ShardedPreparation {
        let mut prepared = self.prepare(identity, keyspace, value);
        if let InsertPreparation::Prepared(entry) = &mut prepared.preparation {
            entry.post_publish = true;
        }
        prepared
    }

    /// Only a prepared entry reaches a table. Every rejection is counted with
    /// atomics alone, so an enabled cache never locks to reject. A disabled
    /// cache returns first and records nothing.
    pub fn insert_prepared(&self, prepared: ShardedPreparation) -> bool {
        if !self.enabled {
            return false;
        }
        let shard = &self.shards[prepared.shard & self.mask];
        match prepared.preparation {
            InsertPreparation::Prepared(mut entry) => {
                if entry.value.len() > COPY_UNDER_LOCK_BYTES {
                    // Copy a large value outside the lock, and only when the
                    // table would admit it now; insertion decides again.
                    let refused = shard.lock().admit(&entry).is_none();
                    if refused {
                        #[cfg(test)]
                        bump(&shard.counters.decisions.bypass_admission);
                        return false;
                    }
                    entry.value = detach(&entry.value);
                    entry.detached = true;
                }
                shard.lock().insert(entry)
            }
            InsertPreparation::Oversize => {
                #[cfg(test)]
                bump(&shard.counters.decisions.rejected_oversize);
                false
            }
            InsertPreparation::Disabled => false,
        }
    }

    /// [`Self::insert_prepared`] for the members of one batch: entries of one
    /// shard go in under one hold of it, which ends once it copied
    /// [`COPY_UNDER_LOCK_BYTES`] or inserted [`MAX_ENTRIES_UNDER_LOCK`]. A
    /// larger value takes its own path, which copies outside the lock.
    pub(super) fn insert_batch(&self, mut prepared: SmallVec<[ShardedPreparation; 1]>) {
        if !self.enabled {
            return;
        }
        prepared.sort_unstable_by_key(|one| one.shard & self.mask);
        let small = |one: &ShardedPreparation| {
            matches!(&one.preparation,
                InsertPreparation::Prepared(entry) if entry.value.len() <= COPY_UNDER_LOCK_BYTES)
        };
        let mut rest = prepared.into_iter().peekable();
        while let Some(first) = rest.next() {
            let index = first.shard & self.mask;
            let InsertPreparation::Prepared(entry) = first.preparation else {
                self.insert_prepared(first);
                continue;
            };
            if entry.value.len() > COPY_UNDER_LOCK_BYTES {
                self.insert_prepared(ShardedPreparation {
                    shard: index,
                    preparation: InsertPreparation::Prepared(entry),
                });
                continue;
            }
            let mut copied = entry.value.len();
            let mut held = 1;
            let mut table = self.shards[index].lock();
            table.insert(entry);
            while copied < COPY_UNDER_LOCK_BYTES && held < MAX_ENTRIES_UNDER_LOCK {
                let Some(ShardedPreparation {
                    preparation: InsertPreparation::Prepared(entry),
                    ..
                }) = rest.next_if(|one| one.shard & self.mask == index && small(one))
                else {
                    break;
                };
                copied += entry.value.len();
                held += 1;
                table.insert(entry);
            }
        }
    }

    /// Sum of every shard's counters. Lock-free; a concurrent update may be
    /// counted by some shards and not yet by others.
    pub(super) fn stats(&self) -> ReadCacheStats {
        let mut total = ReadCacheStats::default();
        for shard in self.shards.iter() {
            total.accumulate(&shard.counters.snapshot(self.shard_metadata_bytes));
        }
        total
    }

    pub(super) fn per_keyspace_stats(&self) -> [PerKeyspaceReadCacheStats; KEYSPACE_COUNTER_COUNT] {
        let mut total = [PerKeyspaceReadCacheStats::default(); KEYSPACE_COUNTER_COUNT];
        for shard in self.shards.iter() {
            shard.counters.add_per_keyspace(&mut total);
        }
        total
    }


    /// Evict every entry of `keyspace` older than the `DropCells` batch at
    /// `version`. The cache no longer retains keys, so the dropped cell range
    /// cannot be matched here; evicting the older entries of the affected
    /// keyspace is conservative (a cache hit is never authoritative) and a
    /// dropped range belongs to a keyspace whose rows are being removed
    /// wholesale. Index masks already hide these identities from reads. Locks
    /// one shard at a time and never holds two.
    pub(super) fn evict_dropped(
        &self,
        keyspace: crate::key_shape::KeySpace,
        version: crate::distributed::types::BatchVersion,
    ) {
        if !self.enabled {
            return;
        }
        for shard in self.shards.iter() {
            let mut table = shard.lock();
            for slot in 0..table.slots.len() {
                let evict = table.slots[slot].as_ref().is_some_and(|entry| {
                    entry.key.keyspace == keyspace.0 && entry.key.identity.batch < version
                });
                if evict {
                    table.evict(slot);
                }
            }
        }
    }
}

#[cfg_attr(not(test), path = "read_cache/hooks.rs")]
#[cfg_attr(test, path = "read_cache/test_hooks.rs")]
mod hooks;
mod stats;
mod table;
pub use stats::{KEYSPACE_COUNTER_COUNT, PerKeyspaceReadCacheStats, ReadCacheStats};
use stats::{KeyspaceCounters, ShardCounters, bump};
use table::{AccessHistory, CacheKey, CacheTable, Entry, InsertPreparation, detach};

#[cfg(test)]
#[path = "read_cache/test_access.rs"]
mod test_access;
#[cfg(test)]
pub(super) use test_access::CacheProbe;
#[cfg(test)]
#[path = "read_cache/tests.rs"]
mod tests;

#[cfg(test)]
#[path = "read_cache/entry_charge_tests.rs"]
mod entry_charge_tests;
