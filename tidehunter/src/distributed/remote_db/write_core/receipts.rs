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
//! Two structures. `ReceiptRing` decides what leaves the window: push `n` takes
//! slot `n % capacity`, so the ring holds the last `capacity` pushes. Each slot
//! has its own lock, so publishers meet on the ordinal counter only, never on a
//! lock of the whole database. `ReceiptIndex` answers the write hot path's probe
//! behind one per-shard `parking_lot::Mutex`, by operation hash. The shard
//! count is `crate::distributed::remote_db::write_core::shard_count(parallelism)`,
//! i.e. `parallelism * 8` clamped to `[64, 4096]` and rounded up to a power of
//! two — the mask below requires exactly that.
//!
//! Lock order: a ring slot, then one index shard at a time. A push holds its
//! slot until the index shows its receipt and no longer shows the receipt it
//! displaced, so a later push of the same slot finds both in place. An index
//! shard is a **leaf**: nothing is taken while one is held.
//!
//! The window is ordered by push ordinal, not by slot lock. A publisher that
//! stalls between drawing its ordinal and locking its slot while `capacity`
//! newer push calls draw theirs can find its slot taken: its receipt never
//! enters the window, and a retry re-applies the write, as for any receipt
//! older than the window.
//!
//! What a probe sees during a push: the index changes one whole entry at a
//! time, so it never returns a torn or a foreign receipt. Between the slot
//! write and the index write it misses the receipt being pushed. The retry
//! then still finds the generation in the in-flight table, which publication
//! retires only after the push returned. The displaced receipt can answer until
//! the push removes it; that is the version its operation was published with.
//!
//! Ordering against in-flight ownership (write_core): a receipt enters the
//! window **before** the generation's in-flight entry is retired, so a retry
//! that probes the in-flight table first and the window second observes one of
//! them at every instant.

use super::super::{RecentReceipt, WAL_REPLAY_WINDOW_BATCHES};
use super::operation_hash::OperationState;
use super::shard_count;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::hash::BuildHasher;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

const INDEX_ENTRY_BYTES: usize = std::mem::size_of::<([u8; 16], Pushed)>();

/// One receipt and the ordinal of the push that put it in the window.
#[derive(Clone, Copy)]
struct Pushed {
    ordinal: u64,
    receipt: RecentReceipt,
}

/// The last published receipts, with an operation index. A clone is another
/// handle on the same window.
#[derive(Clone)]
pub(in crate::distributed::remote_db) struct ReceiptWindow {
    ring: Arc<ReceiptRing>,
    index: Arc<ReceiptIndex>,
}

/// The counter every push increments, on its own cache line.
#[repr(align(64))]
struct NextOrdinal(AtomicU64);

/// The newest push that landed on one slot. Its own cache line: consecutive
/// ordinals are pushed by different threads.
#[repr(align(64))]
struct RingSlot(Mutex<Option<Pushed>>);

struct ReceiptRing {
    next: NextOrdinal,
    /// Hard bound on the window. Production is the native-derived replay
    /// window; a test may construct a shorter one to observe the documented
    /// re-apply behaviour.
    slots: Box<[RingSlot]>,
    /// Test-only: the next push sends once between its slot write and its index
    /// write, then waits for the resume.
    #[cfg(test)]
    pause: Mutex<
        Option<(
            std::sync::mpsc::SyncSender<()>,
            std::sync::mpsc::Receiver<()>,
        )>,
    >,
}

/// One shard of the receipt probe: operation id to its recent receipt.
type ReceiptShard = Mutex<HashMap<[u8; 16], Pushed, OperationState>>;

/// Sharded operation → receipt probe. Written by the publishing threads, read
/// by every write admission.
///
/// A receipt shard is a **leaf** lock: nothing is taken while one is held (no
/// publisher, no in-flight shard, no key shard, no owner order, no slot and no
/// call-out), which is what keeps it compatible with the allocation order
/// `in-flight shards → key shards → owner order → slot`. A future edit that
/// calls out under a shard would create the cycle.
pub(in crate::distributed::remote_db) struct ReceiptIndex {
    shards: Box<[ReceiptShard]>,
    hash: OperationState,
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
            shards: (0..shards)
                .map(|_| Mutex::new(HashMap::with_hasher(OperationState::new())))
                .collect(),
            hash: OperationState::new(),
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
    /// probe (`WriteCore::receipts`).
    pub(in crate::distributed::remote_db) fn get(
        &self,
        operation: &[u8; 16],
    ) -> Option<RecentReceipt> {
        self.shard(operation)
            .lock()
            .get(operation)
            .map(|pushed| pushed.receipt)
    }

    /// Bytes held by the ring and the index, for the resident-memory report.
    /// Lock free.
    pub(in crate::distributed::remote_db) fn resident_bytes(&self) -> usize {
        self.resident.load(Ordering::Relaxed)
    }

    /// Makes `pushed` this operation's answer, unless a later push already is.
    fn insert(&self, pushed: Pushed) {
        let operation = pushed.receipt.id.operation;
        let mut shard = self.shard(&operation).lock();
        let before = shard.capacity();
        let entry = shard.entry(operation).or_insert(pushed);
        if entry.ordinal < pushed.ordinal {
            *entry = pushed;
        }
        self.account(
            before * INDEX_ENTRY_BYTES,
            shard.capacity() * INDEX_ENTRY_BYTES,
        );
    }

    /// Removes a displaced push if its operation's entry still names it. A
    /// newer receipt of the same id is never evicted by the older one's
    /// departure.
    fn remove(&self, displaced: &Pushed) {
        let operation = &displaced.receipt.id.operation;
        let mut shard = self.shard(operation).lock();
        if shard
            .get(operation)
            .is_some_and(|entry| entry.ordinal == displaced.ordinal)
        {
            let before = shard.capacity();
            shard.remove(operation);
            self.account(
                before * INDEX_ENTRY_BYTES,
                shard.capacity() * INDEX_ENTRY_BYTES,
            );
        }
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.shards.iter().map(|shard| shard.lock().len()).sum()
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

    fn shard(&self, operation: &[u8; 16]) -> &ReceiptShard {
        &self.shards[self.hash.hash_one(operation) as usize & (self.shards.len() - 1)]
    }
}

impl ReceiptWindow {
    pub(in crate::distributed::remote_db) fn new() -> Self {
        Self::with_capacity(WAL_REPLAY_WINDOW_BATCHES)
    }

    pub(in crate::distributed::remote_db) fn with_capacity(capacity: usize) -> Self {
        let cap = capacity.min(WAL_REPLAY_WINDOW_BATCHES);
        assert!(cap > 0, "a retry window holds at least one receipt");
        let ring = ReceiptRing {
            next: NextOrdinal(AtomicU64::new(0)),
            slots: (0..cap).map(|_| RingSlot(Mutex::new(None))).collect(),
            #[cfg(test)]
            pause: Mutex::new(None),
        };
        let index = ReceiptIndex::new(crate::parallelism::available());
        index.account(0, cap * std::mem::size_of::<RingSlot>());
        Self {
            ring: Arc::new(ring),
            index: Arc::new(index),
        }
    }

    #[cfg(test)]
    pub(in crate::distributed::remote_db) fn len(&self) -> usize {
        self.index.len()
    }

    /// The receipts the window answers with, oldest push first.
    #[cfg(test)]
    pub(in crate::distributed::remote_db) fn iter(&self) -> impl Iterator<Item = RecentReceipt> {
        let mut held: Vec<Pushed> = self
            .ring
            .slots
            .iter()
            .filter_map(|slot| *slot.0.lock())
            .filter(|pushed| {
                self.index
                    .get(&pushed.receipt.id.operation)
                    .is_some_and(|answer| answer.version == pushed.receipt.version)
            })
            .collect();
        held.sort_unstable_by_key(|pushed| pushed.ordinal);
        held.into_iter().map(|pushed| pushed.receipt)
    }

    /// The published receipt of `operation`, when it is still in the window.
    ///
    /// Read on the write hot path, so it touches one index shard and never a
    /// ring slot.
    #[cfg(test)]
    pub(in crate::distributed::remote_db) fn get(
        &self,
        operation: &[u8; 16],
    ) -> Option<RecentReceipt> {
        self.index.get(operation)
    }

    /// A handle that answers [`Self::get`]. The engine keeps one for its write
    /// path; it is the same index, so a push is visible to every probe at once.
    pub(in crate::distributed::remote_db) fn probe(&self) -> Arc<ReceiptIndex> {
        Arc::clone(&self.index)
    }

    /// Record one published batch. The oldest push leaves once the window is
    /// full; a re-applied operation id answers with its newer version.
    pub(in crate::distributed::remote_db) fn push(&self, receipt: RecentReceipt) {
        // Relaxed: the ordinal only names a slot and ranks two pushes of it;
        // the slot lock orders what lands there.
        let ordinal = self.ring.next.0.fetch_add(1, Ordering::Relaxed);
        self.push_at(ordinal, receipt);
    }

    fn push_at(&self, ordinal: u64, receipt: RecentReceipt) {
        let slots = &self.ring.slots;
        let mut slot = slots[(ordinal % slots.len() as u64) as usize].0.lock();
        // A push of `ordinal + capacity`, or a later one, can take the slot
        // first. Then a whole window was published after this receipt: it is
        // already outside the window.
        if slot.is_some_and(|held| held.ordinal > ordinal) {
            return;
        }
        let pushed = Pushed { ordinal, receipt };
        let displaced = slot.replace(pushed);
        #[cfg(test)]
        self.test_pause();
        self.index.insert(pushed);
        if let Some(displaced) = displaced {
            self.index.remove(&displaced);
        }
    }

    #[cfg(test)]
    fn test_pause(&self) {
        let pause = self.ring.pause.lock().take();
        if let Some((entered, resume)) = pause {
            let _ = entered.try_send(());
            let _ = resume.recv();
        }
    }

    /// Bytes held by the ring and the index, for the resident-memory report.
    /// Lock free.
    pub(in crate::distributed::remote_db) fn resident_bytes(&self) -> usize {
        self.index.resident_bytes()
    }

    /// Upper bound of [`Self::resident_bytes`].
    ///
    /// The ring is allocated once with one slot per receipt of the window. The
    /// index holds the operations of the ring, so at most `cap` live entries in
    /// total, and a std `HashMap` keeps at most twice that many slots plus one
    /// round-up step per shard: it fits in twice the element count, plus one
    /// slot per index shard.
    #[cfg(test)]
    pub(in crate::distributed::remote_db) fn resident_bound() -> usize {
        let cap = WAL_REPLAY_WINDOW_BATCHES;
        let shards = shard_count(crate::parallelism::available());
        cap * std::mem::size_of::<RingSlot>() + (2 * cap + shards) * INDEX_ENTRY_BYTES
    }
}

#[cfg(test)]
#[path = "receipts_tests.rs"]
mod tests;
