//! Bounded, derivative cache of verified immutable Value-WAL members.
//!
//! The native index is authoritative and yields the position of a read's newest
//! write. Here the cache key is that write's *logical identity* only: the batch
//! version and the member's operation index. The physical address is excluded on
//! purpose, because relocation re-points a value's address without changing the
//! version, and a re-pointed value must still hit its cached bytes. Key bytes are
//! not retained either: the index already has the key, so an entry holds the
//! decoded value bytes alone.
//!
//! Membership and integrity are settled before insertion: the read path verified
//! the coordinator's per-member CRC-32 and decoded the native entry with the
//! native helper. Reference digests are not part of the hybrid design
//! (owner-accepted parity weakening).
//!
//! This cache is private to one open authority and starts empty after replay.
//! The native checkpoint latch and the index cut decide which position a read
//! resolves to; a cached identity cannot authorize an expired cut or make a
//! retired WAL file reachable. As in native `DecompressCache::get`, a cached good
//! copy is not evidence of current node health or absence of later disk
//! corruption, and must never be used as a durability acknowledgement.
//!
//! RocksDB's unique file identity plus offset cache keys inspire exact immutable
//! identity; its CLOCK cache and Tidehunter's native decompression cache inspire
//! second-chance eviction. A flat four-way table stores handles and identity
//! tags. Tag matches dereference one Entry; full equality still decides a hit.
//!
//! # Concurrency
//!
//! The cache is `N` independent shards (power of two, chosen once at
//! construction, never persisted). An identity routes to its shard by a stable
//! hash of the logical version ([`StableHasher`], never `RandomState`). A shard
//! owns its CLOCK table, admission history and byte budget (`budget / N`); no
//! operation touches two shards, so there is no lock order to respect. Each table
//! sits behind its own mutex whose critical section is one bounded probe or
//! insertion: no I/O or callback. Payload detachment stays outside the lock. A
//! vacant slot allocates one small Entry; replacement reuses that slot's Box.
//! Hits allocate nothing.
//!
//! Counters are per-shard relaxed atomics in their own cache line, outside the
//! mutex, and are summed on read. Statistics never lock. A disabled cache has
//! no table to protect: lookups and insertions only bump striped atomics and
//! take no lock at all.
//!
//! The largest resident charge is the shard budget minus fixed arrays. A sharded
//! cache keeps at least [`MIN_SHARD_BYTES`] per shard, so small budgets still
//! get several locks; a record above its shard's allowance is not cached.
//! Budgets below twice that use one shard. A protected keyspace reserves one
//! quarter of the resident allowance.
//!
//! An insertion takes its shard lock once: admission, placement and the copy
//! of a value up to [`COPY_UNDER_LOCK_BYTES`] happen in one hold. A larger
//! value is copied outside the lock, between an admission check and the
//! insertion, to bound the hold. The entries of one batch in one shard share
//! a hold, bounded by [`COPY_UNDER_LOCK_BYTES`] copied and
//! [`MAX_ENTRIES_UNDER_LOCK`] entries.
//!
//! # Retained memory
//!
//! Every fill the table stores is a copy of the value in an exact-size
//! allocation (`detach`), whatever backs the caller's `Bytes`. A refused fill
//! copies nothing, except a value above [`COPY_UNDER_LOCK_BYTES`] that the
//! table admits and then cannot place: its copy is made before the insertion.
//! A value that is a
//! slice of a pooled or aligned read block (live/sealed NVMe-oF reads, up to
//! several KiB for a 1 KiB value) therefore never pins that block, and the
//! charged payload equals the bytes the cache really retains. There is no
//! size threshold: the copy cost is one small memcpy per admitted fill.
//!
//! Every live entry pays value bytes, the existing nonempty byte-owner header,
//! and `size_of::<Entry>() + ENTRY_ALLOCATOR_BYTES`. The 8-byte Entry allowance
//! models allocator overhead; its exact size depends on the allocator.
//! This is an accounting model, not an RSS bound: allocator rounding of byte
//! owners, instrumentation, shard locks and caller-held clones remain outside it.
//! Per-slot fixed bytes are one optional Box handle, one u64 tag and one history
//! item (32 bytes here). For shard budget b, allocate
//! `4 * floor(b / (FIXED_SLOT_BYTES + MIN_ENTRY_CHARGE) / 4)` slots.
//! The minimum charge includes a conservative record-size estimate. Fixed
//! arrays use at most 8% of b. No payload floor is reserved per slot.
//! Disabled tiny caches allocate no slot arrays. CLOCK uses at most 64 steps.
//!
//! Sources:
//! <https://github.com/facebook/rocksdb/blob/main/cache/cache_key.h>
//! <https://github.com/facebook/rocksdb/wiki/Block-Cache>
//! Admission adapts CacheLib's bounded RejectFirstAP access history, but keeps
//! first-touch probationary entries for native-style read-after-write. A reused
//! entry beats a first-touch candidate; repeated misses can earn admission.
//! Second chance is applied to exact identities, not mutable key chains.
//! <https://github.com/facebook/CacheLib/blob/a24370092f0bd6fa7145b2f01c3e50e63edd6a6e/cachelib/allocator/NvmAdmissionPolicy.h#L175-L249>.
//! FASTER Appendix D and F2 §7 likewise use a bounded read-hot copy while the
//! log/index remains authoritative. Placement hashes the identity; full
//! immutable-identity equality still decides a hit, including when a physical
//! address differs or tags collide.
//! <https://doi.org/10.1145/3183713.3196898> (FASTER, Appendix D)
//! <https://arxiv.org/abs/2305.01516v3> (F2, §7)
//! <https://github.com/microsoft/garnet/blob/v1.0.82/libs/storage/Tsavorite/cs/src/core/Index/Tsavorite/Implementation/ReadCache.cs>

use crate::distributed::shard_lock::StableHasher;
use crate::distributed::types::MutationVersion;
use hooks::LockCount;
use minibytes::Bytes;
use parking_lot::{Mutex, MutexGuard};
use smallvec::SmallVec;
use std::collections::hash_map::RandomState;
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

/// Private per-open cache placement policy. The Sui exceptions are resolved
/// from the persisted shape's live names once, never from positional guesses.
#[derive(Clone, Copy, Default)]
pub(super) struct ReadCachePolicy {
    protected_keyspace: Option<u8>,
    skip_post_publish_warming: [u64; 4],
}

impl ReadCachePolicy {
    pub(super) fn for_sui_shape(shape: &crate::key_shape::KeyShape) -> Self {
        let mut policy = Self {
            protected_keyspace: shape
                .iter_ks()
                .find(|keyspace| {
                    !keyspace.destroyed() && keyspace.name() == "certified_checkpoints"
                })
                .map(|keyspace| keyspace.id().0),
            ..Self::default()
        };
        if policy.protected_keyspace.is_some() {
            for keyspace in shape.iter_ks().filter(|keyspace| !keyspace.destroyed()) {
                if matches!(
                    keyspace.name(),
                    "checkpoint_by_digest"
                        | "checkpoint_sequence_by_contents_digest"
                        | "watermarks"
                ) {
                    let id = usize::from(keyspace.id().0);
                    policy.skip_post_publish_warming[id / 64] |= 1u64 << (id % 64);
                }
            }
        }
        policy
    }

    fn skips_post_publish_warming(&self, keyspace: u8) -> bool {
        let id = usize::from(keyspace);
        self.skip_post_publish_warming[id / 64] & (1u64 << (id % 64)) != 0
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
                        bump(&shard.counters.bypass_admission);
                        return false;
                    }
                    entry.value = detach(&entry.value);
                    entry.detached = true;
                }
                shard.lock().insert(entry)
            }
            rejected => {
                shard.counters.record_rejection(&rejected);
                false
            }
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
            let mut table = self.shards[index].table.lock();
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
        let mut total = ReadCacheStats {
            budget_bytes: self.budget_bytes,
            ..ReadCacheStats::default()
        };
        for shard in self.shards.iter() {
            total.accumulate(
                &shard
                    .counters
                    .snapshot(self.shard_budget_bytes, self.shard_metadata_bytes),
            );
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

    /// Install a placement policy on an empty cache. Rare; locks each shard in
    /// turn and never holds two.
    pub(super) fn configure_policy(&self, policy: ReadCachePolicy) {
        for shard in self.shards.iter() {
            shard.lock().configure_policy(policy);
        }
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
use stats::{ShardCounters, bump};
use table::{AccessHistory, CacheKey, CacheTable, Entry, InsertPreparation, detach};

#[cfg(test)]
#[path = "read_cache/test_access.rs"]
mod test_access;
#[cfg(test)]
#[path = "read_cache/tests.rs"]
mod tests;

#[cfg(test)]
#[path = "read_cache/entry_charge_tests.rs"]
mod entry_charge_tests;
