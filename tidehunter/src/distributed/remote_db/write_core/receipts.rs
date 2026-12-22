//! Bounded retry window of published batches.
//!
//! A repeated operation id must return its original version: Sui retries a
//! write after an uncertain timeout, and a retry that appended again would
//! spend owner bytes for no effect. Native single-node TideHunter has no
//! operation ids at all, so the distributed layer keeps the last
//! [`WAL_REPLAY_WINDOW_BATCHES`] published receipts and re-applies anything
//! older (owner-accepted weakening). This is deliberately not an identity
//! table: it holds no in-flight generation, no class and no admission credit.
//!
//! Two structures, one truth. `order` is the ring itself and is mutated only by
//! the publication actor, which owns it as a field of `PublisherState`
//! (publication pushes, eviction pops, open and the checkpoint capture replace
//! or read it). `index` answers the write hot path's probe behind one per-shard
//! `parking_lot::Mutex`; it is never taken by the actor, so a put never waits
//! behind index insertion or another owner's publication. The shard count is
//! `crate::distributed::remote_db::write_core::shard_count(parallelism)`, i.e.
//! `parallelism * 8` clamped to `[64, 4096]` and rounded up to a power of two —
//! the mask below requires exactly that. Every mutation of `order` performs its
//! matching `index` mutation on the same thread, before it advances the
//! watermark, so the two never disagree; only `get` reads the index alone.
//!
//! Ordering against in-flight ownership (write_core): a receipt enters `order`
//! **before** the generation's in-flight entry is retired, so a retry that
//! probes the in-flight table first and the window second observes one of them
//! at every instant.

use super::super::{RecentReceipt, WAL_REPLAY_WINDOW_BATCHES};
use super::shard_count;
use parking_lot::Mutex;
use std::collections::{HashMap, VecDeque, hash_map::RandomState};
use std::hash::BuildHasher;
use std::sync::atomic::{AtomicUsize, Ordering};

const RING_ENTRY_BYTES: usize = std::mem::size_of::<RecentReceipt>();
const INDEX_ENTRY_BYTES: usize = std::mem::size_of::<([u8; 16], RecentReceipt)>();

/// The last published receipts, oldest first, with an operation index.
pub(in crate::distributed::remote_db) struct ReceiptWindow {
    /// Hard bound on `order.len()`. Production is the native-derived replay
    /// window; a test may construct a shorter one to observe the documented
    /// re-apply behaviour.
    cap: usize,
    order: VecDeque<RecentReceipt>,
    index: std::sync::Arc<ReceiptIndex>,
}

/// One shard of the receipt probe: operation id to its recent receipt.
type ReceiptShard = Mutex<HashMap<[u8; 16], RecentReceipt>>;

/// Sharded operation → receipt probe. Written only by the publication actor, so
/// each shard has a single logical writer; read without it by
/// every write admission.
///
/// Lock tree: a receipt shard is a **leaf**. Nothing is taken while one is held
/// (no publisher, no in-flight shard, no key shard, no owner order, no slot and
/// no call-out), which is what keeps `publisher → receipt shard` compatible with
/// the allocation order `in-flight shards → key shards → owner order → slot`.
/// A future edit that calls out under a shard would create the cycle.
pub(in crate::distributed::remote_db) struct ReceiptIndex {
    shards: Box<[ReceiptShard]>,
    hash: RandomState,
    /// Bytes of the window's ring and of every shard table, kept up to date by
    /// each capacity change so that no reader takes a lock. `Relaxed`:
    /// diagnostic only, no data is published through it.
    resident: AtomicUsize,
}

impl ReceiptIndex {
    fn new(parallelism: usize) -> Self {
        let shards = shard_count(parallelism);
        // `shard` masks with `& (len - 1)`; a non-power-of-two count would alias
        // shards silently and skew the probe instead of failing.
        assert!(
            shards.is_power_of_two(),
            "receipt index shard count {shards} is not a power of two",
        );
        Self {
            shards: (0..shards).map(|_| Mutex::new(HashMap::new())).collect(),
            hash: RandomState::new(),
            resident: AtomicUsize::new(0),
        }
    }

    /// Records one container's size change. The caller serializes the changes
    /// of that container, so its share of the total never goes below zero.
    fn account(&self, before: usize, after: usize) {
        if after > before {
            self.resident.fetch_add(after - before, Ordering::Relaxed);
        } else if before > after {
            self.resident.fetch_sub(before - after, Ordering::Relaxed);
        }
    }

    /// The receipt a retry of `operation` answers with; the write path's
    /// lock-free probe (`WriteCore::receipts`).
    pub(in crate::distributed::remote_db) fn get(
        &self,
        operation: &[u8; 16],
    ) -> Option<RecentReceipt> {
        self.shard(operation).lock().get(operation).copied()
    }

    /// Bytes held by the ring and the index, for the resident-memory report.
    /// Lock free.
    pub(in crate::distributed::remote_db) fn resident_bytes(&self) -> usize {
        self.resident.load(Ordering::Relaxed)
    }

    /// Insert and return the receipt this operation previously answered with.
    fn insert(&self, receipt: RecentReceipt) -> Option<RecentReceipt> {
        let mut shard = self.shard(&receipt.id.operation).lock();
        let before = shard.capacity();
        let previous = shard.insert(receipt.id.operation, receipt);
        self.account(
            before * INDEX_ENTRY_BYTES,
            shard.capacity() * INDEX_ENTRY_BYTES,
        );
        previous
    }

    /// Remove `receipt` if it is still this operation's answer. A newer receipt
    /// for the same id is never evicted by the older one's departure.
    fn remove(&self, receipt: &RecentReceipt) {
        let mut shard = self.shard(&receipt.id.operation).lock();
        if shard
            .get(&receipt.id.operation)
            .is_some_and(|entry| entry.version == receipt.version)
        {
            let before = shard.capacity();
            shard.remove(&receipt.id.operation);
            self.account(
                before * INDEX_ENTRY_BYTES,
                shard.capacity() * INDEX_ENTRY_BYTES,
            );
        }
    }

    fn len(&self) -> usize {
        self.shards.iter().map(|shard| shard.lock().len()).sum()
    }

    #[cfg(test)]
    fn clear(&self) {
        for shard in &self.shards {
            let mut shard = shard.lock();
            let before = shard.capacity();
            shard.clear();
            self.account(
                before * INDEX_ENTRY_BYTES,
                shard.capacity() * INDEX_ENTRY_BYTES,
            );
        }
    }

    /// The shard walk that `resident` replaces, for the counter's test.
    #[cfg(test)]
    fn walked_bytes(&self) -> usize {
        self.shards
            .iter()
            .map(|shard| shard.lock().capacity() * INDEX_ENTRY_BYTES)
            .sum()
    }

    #[cfg(test)]
    fn shard_count(&self) -> usize {
        self.shards.len()
    }

    fn shard(&self, operation: &[u8; 16]) -> &Mutex<HashMap<[u8; 16], RecentReceipt>> {
        &self.shards[self.hash.hash_one(operation) as usize & (self.shards.len() - 1)]
    }
}

impl ReceiptWindow {
    pub(in crate::distributed::remote_db) fn new() -> Self {
        Self::with_capacity(WAL_REPLAY_WINDOW_BATCHES)
    }

    pub(in crate::distributed::remote_db) fn with_capacity(capacity: usize) -> Self {
        let cap = capacity.min(WAL_REPLAY_WINDOW_BATCHES);
        let order = VecDeque::with_capacity(cap);
        let index = ReceiptIndex::new(crate::parallelism::available());
        index.account(0, order.capacity() * RING_ENTRY_BYTES);
        Self {
            cap,
            order,
            index: std::sync::Arc::new(index),
        }
    }

    #[cfg(test)]
    pub(in crate::distributed::remote_db) fn len(&self) -> usize {
        self.order.len()
    }

    #[cfg(test)]
    pub(in crate::distributed::remote_db) fn iter(&self) -> impl Iterator<Item = &RecentReceipt> {
        self.order.iter()
    }

    /// The published receipt of `operation`, when it is still in the window.
    ///
    /// Read on the write hot path, so it touches one index shard and never the
    /// publication actor's thread.
    #[cfg(test)]
    pub(in crate::distributed::remote_db) fn get(
        &self,
        operation: &[u8; 16],
    ) -> Option<RecentReceipt> {
        self.index.get(operation)
    }

    /// A handle that answers [`Self::get`] without the publication state. The
    /// engine keeps one next to the publication actor's state; it is the same
    /// index, so a push from the actor is visible to every probe at once.
    pub(in crate::distributed::remote_db) fn probe(&self) -> std::sync::Arc<ReceiptIndex> {
        std::sync::Arc::clone(&self.index)
    }

    /// Record one published batch. The oldest entry leaves once the window is
    /// full; a re-applied operation id replaces its older entry in place.
    ///
    /// Callers hold the mutex that guards this window (`PublisherState` or the
    /// retry-window lock under parallel publication), which serializes every
    /// `order` mutation against `iter` and the checkpoint capture.
    pub(in crate::distributed::remote_db) fn push(&mut self, receipt: RecentReceipt) {
        if let Some(previous) = self.index.insert(receipt) {
            // Re-applied operation id: only the newer version may answer a retry.
            self.order.retain(|entry| entry.version != previous.version);
        }
        let before = self.order.capacity();
        self.order.push_back(receipt);
        while self.order.len() > self.cap {
            if let Some(previous) = self.order.pop_front() {
                self.index.remove(&previous);
            }
        }
        self.index.account(
            before * RING_ENTRY_BYTES,
            self.order.capacity() * RING_ENTRY_BYTES,
        );
    }

    /// Install the window a persisted snapshot carried. Entries keep their
    /// order; anything beyond the cap is dropped from the oldest end, exactly
    /// as a head of publication would have done.
    #[cfg(test)]
    pub(in crate::distributed::remote_db) fn replace(
        &mut self,
        order: impl IntoIterator<Item = RecentReceipt>,
    ) {
        self.order.clear();
        // The ring was cleared, so every index entry is stale: a push below
        // would keep the old operation's entry forever otherwise.
        self.index.clear();
        for receipt in order {
            self.push(receipt);
        }
    }

    /// Bytes held by the ring and the index, for the resident-memory report.
    #[cfg(test)]
    pub(in crate::distributed::remote_db) fn resident_bytes(&self) -> usize {
        self.index.resident_bytes()
    }

    /// Upper bound of [`Self::resident_bytes`].
    ///
    /// The ring holds at most `cap` receipts and never grows past its requested
    /// capacity. Each index shard holds at most the operation ids of the ring, so
    /// at most `cap` live entries in total, and a std `HashMap` keeps at most
    /// twice that many slots plus one round-up step per shard. Both containers
    /// therefore fit in twice the element count of each, plus one slot per index
    /// shard.
    #[cfg(test)]
    pub(in crate::distributed::remote_db) fn resident_bound() -> usize {
        let cap = WAL_REPLAY_WINDOW_BATCHES;
        let shards = shard_count(crate::parallelism::available());
        2 * cap * RING_ENTRY_BYTES + (2 * cap + shards) * INDEX_ENTRY_BYTES
    }
}

impl Drop for ReceiptWindow {
    fn drop(&mut self) {
        debug_assert_eq!(
            self.order.len(),
            self.index.len(),
            "retry window ring and index disagree",
        );
    }
}

#[cfg(test)]
#[path = "receipts_tests.rs"]
mod tests;
