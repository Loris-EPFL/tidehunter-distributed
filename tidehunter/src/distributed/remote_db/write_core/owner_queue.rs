use crate::distributed::codec::CompleteBatch;
use crate::lock_metrics::{LockClass, MutexProbe, ProbedMutex};
use parking_lot::Mutex;
use smallvec::SmallVec;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tidehunter_sync_core::wake::{ParkedAt, WaitAt};

const ALLOCATED: u64 = 1;
const READY: u64 = 2;

/// Owner-queue head state after a drain that rejected no batch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum HeadStop {
    /// The head is at or past the ordered control or snapshot bound.
    Fence,
    /// The head entry is not allocated yet.
    Empty,
    /// The head entry is allocated and not READY yet.
    Allocated,
}

struct OwnerEntry {
    state: AtomicU64,
    /// The sequence, the batch and whether the put that queued it carries an
    /// armed stage sample. The sample rides the handoff so the frame that ends
    /// up carrying the batch is the cohort of that put.
    batch: Mutex<Option<(u64, Arc<CompleteBatch>, bool)>>,
}

/// One worker consumes this bounded ring; callers reserve while holding the
/// identity/key locks, then encode without a lock. Live owner entries are a
/// subset of admitted sequencer slots, so admission also bounds this queue.
#[repr(align(64))]
pub(crate) struct OwnerQueue {
    /// The increasing version of this owner's stream, one acquisition per
    /// owner per allocation window; charged to `LockClass::OwnerOrder`.
    order: ProbedMutex<u64>,
    /// `order`'s next sequence, stored (Release) under its lock, for the
    /// worker's poll without it.
    allocated_below: AtomicU64,
    entries: Box<[OwnerEntry]>,
    head: AtomicU64,
    parked: ParkedAt,
}

pub(super) struct LockedOwnerOrders<'a> {
    /// Inline for the one or two owners a put or small window locks.
    owners: SmallVec<[(usize, &'a OwnerQueue, MutexProbe<'a, u64>); 2]>,
}

impl LockedOwnerOrders<'_> {
    pub(super) fn reserve(
        &mut self,
        owner: usize,
        allocate: impl FnOnce() -> u64,
    ) -> Option<(u64, u64)> {
        let position = self.owners.partition_point(|entry| entry.0 < owner);
        let entry = self
            .owners
            .get_mut(position)
            .filter(|entry| entry.0 == owner)?;
        Some(entry.1.reserve_ordered(&mut entry.2, allocate))
    }
}

impl OwnerQueue {
    pub(crate) fn new(capacity: usize) -> Self {
        assert!(capacity != 0, "validated nonzero pending capacity");
        Self {
            order: ProbedMutex::new(1, LockClass::OwnerOrder),
            allocated_below: AtomicU64::new(1),
            entries: (0..capacity)
                .map(|_| OwnerEntry {
                    state: AtomicU64::new(0),
                    batch: Mutex::new(None),
                })
                .collect(),
            head: AtomicU64::new(1),
            parked: ParkedAt::default(),
        }
    }

    /// Freezes all selected owner orders, ascending and deduplicated, so
    /// preflight can fail without allocating any member of the window.
    pub(super) fn with_owners<T>(
        owners: &[(usize, &Self)],
        allocate: impl FnOnce(&mut LockedOwnerOrders<'_>) -> T,
    ) -> T {
        let mut owners: SmallVec<[(usize, &Self); 2]> = SmallVec::from_slice(owners);
        owners.sort_unstable_by_key(|entry| entry.0);
        owners.dedup_by_key(|entry| entry.0);
        let owners = owners
            .into_iter()
            .map(|(index, queue)| (index, queue, queue.order.lock()))
            .collect();
        allocate(&mut LockedOwnerOrders { owners })
    }

    #[cfg(test)]
    pub(crate) fn reserve(&self, draw: impl FnOnce() -> u64) -> (u64, u64) {
        let reserved = self.reserve_ordered(&mut self.order.lock(), draw);
        self.announce(reserved.0);
        reserved
    }

    fn reserve_ordered(&self, order: &mut u64, draw: impl FnOnce() -> u64) -> (u64, u64) {
        let owner_sequence = *order;
        assert!(owner_sequence < u64::MAX >> 2, "owner generation exhausted");
        // The global sequence is drawn inside this owner lock, so each physical
        // stream's versions rise even when independent callers encode.
        let sequence = draw();
        *order += 1;
        self.allocated_below.store(*order, Ordering::Release);
        (owner_sequence, sequence)
    }

    /// Marks a reserved entry ALLOCATED; its reserver calls this before
    /// [`Self::ready`]. Until then the worker finds the head not allocated and
    /// stops there, as it does at an ALLOCATED one: only a READY entry is
    /// taken, so no incomplete frame precedes a later one and a control
    /// waiting behind it keeps waiting.
    pub(super) fn announce(&self, owner_sequence: u64) {
        let entry = self.entry(owner_sequence);
        *entry.batch.lock() = None;
        entry
            .state
            .store((owner_sequence << 2) | ALLOCATED, Ordering::Release);
    }

    /// Every reserved owner sequence is below this.
    pub(crate) fn allocated_below(&self) -> u64 {
        self.allocated_below.load(Ordering::Acquire)
    }

    /// Control enqueue and worker snapshots share the allocation order lock.
    /// No caller may wait for channel capacity while holding this lock.
    pub(crate) fn capture_order<T>(&self, capture: impl FnOnce(u64) -> T) -> T {
        capture(*self.order.lock())
    }

    pub(crate) fn head(&self) -> u64 {
        // Acquire observes the worker's ordered consumption frontier.
        self.head.load(Ordering::Acquire)
    }

    fn entry(&self, sequence: u64) -> &OwnerEntry {
        &self.entries[sequence as usize % self.entries.len()]
    }

    pub(crate) fn ready(
        &self,
        owner_sequence: u64,
        sequence: u64,
        batch: impl Into<Arc<CompleteBatch>>,
        sampled: bool,
    ) -> Option<WaitAt> {
        // Converted before the entry lock: an owned batch allocates here.
        let batch = batch.into();
        let entry = self.entry(owner_sequence);
        *entry.batch.lock() = Some((sequence, batch, sampled));
        // Batch handoff: the batch mutex orders the payload, and the SeqCst
        // READY store followed by the claim is the producer's Dekker half.
        entry
            .state
            .store((owner_sequence << 2) | READY, Ordering::SeqCst);
        self.parked.claim()
    }

    #[cfg(test)]
    pub(crate) fn take_ready(
        &self,
        fits: impl FnMut(&CompleteBatch) -> bool,
    ) -> Option<(u64, Arc<CompleteBatch>, bool)> {
        self.take_ready_before(u64::MAX, fits)
    }

    pub(crate) fn take_ready_before(
        &self,
        before_owner_seq: u64,
        mut fits: impl FnMut(&CompleteBatch) -> bool,
    ) -> Option<(u64, Arc<CompleteBatch>, bool)> {
        // Only this owner worker changes head. Acquire also supports park's
        // independent diagnostic/readiness observation without stale data.
        let head = self.head.load(Ordering::Acquire);
        let entry = self.entry(head);
        if head >= before_owner_seq {
            return None;
        }
        let state = entry.state.load(Ordering::Acquire);
        if state >> 2 != head || state & 3 != READY {
            return None;
        }
        let mut batch = entry.batch.lock();
        if !batch.as_ref().is_some_and(|(_, batch, _)| fits(batch)) {
            return None;
        }
        let batch = batch.take();
        self.head.store(head + 1, Ordering::Release);
        batch
    }

    /// Diagnostic classification of the head after a drain stopped without a
    /// rejected batch. A concurrent READY store can race with this read; a
    /// READY head here was not READY when the drain looked.
    pub(crate) fn head_stop(&self, before_owner_seq: u64) -> HeadStop {
        // Only this owner worker changes head; Acquire matches take_ready_before.
        let head = self.head.load(Ordering::Acquire);
        if head >= before_owner_seq {
            return HeadStop::Fence;
        }
        let state = self.entry(head).state.load(Ordering::Acquire);
        if state >> 2 == head {
            HeadStop::Allocated
        } else {
            HeadStop::Empty
        }
    }

    /// Consecutive READY entries at the head before `before_owner_seq`, at most
    /// `limit`. Packing evidence only: callers may make more entries READY.
    pub(crate) fn ready_run(&self, before_owner_seq: u64, limit: usize) -> usize {
        // Only this owner worker changes head; Acquire matches take_ready_before.
        let head = self.head.load(Ordering::Acquire);
        let mut run = 0;
        for sequence in head..before_owner_seq.min(head.saturating_add(limit as u64)) {
            if self.entry(sequence).state.load(Ordering::Acquire) != (sequence << 2) | READY {
                break;
            }
            run += 1;
        }
        run
    }

    /// True means the worker may block at `at`: a READY entry published from
    /// now on wakes that place. A control send wakes both places, and the
    /// worker must check this queue before its next blocking wait.
    pub(crate) fn park(&self, at: WaitAt) -> bool {
        // Worker half of Dekker: the published place, then head state reload.
        self.parked.publish(at, || {
            let head = self.head.load(Ordering::Acquire);
            let state = self.entry(head).state.load(Ordering::SeqCst);
            state >> 2 == head && state & 3 == READY
        })
    }

    /// Whether the head entry is drainable now (READY), without taking a lock.
    ///
    /// `Acquire` pairs with the producer's READY store, so a worker that sees
    /// READY and then takes the batch observes the payload written before it.
    /// Only this queue's worker moves `head`, so a racing producer can change
    /// the entry at the head, never its order.
    pub(crate) fn ready_head(&self) -> bool {
        let head = self.head.load(Ordering::Acquire);
        let state = self.entry(head).state.load(Ordering::Acquire);
        state >> 2 == head && state & 3 == READY
    }

    /// Spin up to `budget` for the head to become READY. Bounded by the clock
    /// and by a fixed iteration count, so a stalled wake or a slow clock can
    /// never hold the worker here. `true` means drain instead of parking.
    ///
    /// A spin pays off only when a producer publishes in this window; it
    /// occupies the worker, so the caller's budget is what limits the cost
    /// (`RemoteDatabaseConfig::inbox_spin_us`, zero by default).
    pub(crate) fn spin_ready(&self, budget: std::time::Duration) -> bool {
        const MAX_ITERATIONS: u32 = 100_000;
        const CLOCK_STRIDE: u32 = 256;
        let until = std::time::Instant::now() + budget;
        for iteration in 0..MAX_ITERATIONS {
            if self.ready_head() {
                return true;
            }
            // The head load is cheap; the clock is not. Sample it every
            // `CLOCK_STRIDE` spins so the spin is mostly loads and pauses.
            if iteration.is_multiple_of(CLOCK_STRIDE) && std::time::Instant::now() >= until {
                return false;
            }
            std::hint::spin_loop();
        }
        false
    }

    pub(crate) fn unpark(&self) {
        self.parked.clear();
    }

    /// Stable test observation while the worker's client mutex prevents drain.
    #[cfg(test)]
    pub(crate) fn snapshot(&self) -> (u64, u64, Vec<(u64, u64, usize)>) {
        let order = self.order.lock();
        let next = *order;
        let head = self.head.load(Ordering::Acquire);
        assert!(next >= head && next - head <= self.entries.len() as u64);
        let mut ready = Vec::with_capacity((next - head) as usize);
        for owner_sequence in (head..next).take(self.entries.len()) {
            let entry = self.entry(owner_sequence);
            let state = entry.state.load(Ordering::Acquire);
            if state == ((owner_sequence << 2) | READY) {
                let batch = entry.batch.lock();
                let (sequence, batch, _) = batch.as_ref().expect("READY owns a complete batch");
                ready.push((owner_sequence, *sequence, batch.mutations().len()));
            }
        }
        (head, next, ready)
    }
}

#[cfg(test)]
mod tests;
