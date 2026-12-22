use crate::distributed::codec::CompleteBatch;
use crate::lock_metrics::{LockClass, MutexProbe, ProbedMutex};
use parking_lot::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

const ALLOCATED: u64 = 1;
const READY: u64 = 2;
const ABORTED: u64 = 3;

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
    batch: Mutex<Option<(u64, CompleteBatch, bool)>>,
}

/// One worker consumes this bounded ring; callers reserve while holding the
/// identity/key locks, then encode without a lock. Live owner entries are a
/// subset of admitted sequencer slots, so admission also bounds this queue.
#[repr(align(64))]
pub(crate) struct OwnerQueue {
    /// The increasing version of this owner's stream, one acquisition per
    /// owner per allocation window; charged to `LockClass::OwnerOrder`.
    order: ProbedMutex<u64>,
    entries: Box<[OwnerEntry]>,
    head: AtomicU64,
    parked: AtomicBool,
}

pub(super) struct LockedOwnerOrders<'a> {
    owners: Vec<(usize, &'a OwnerQueue, MutexProbe<'a, u64>)>,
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
            entries: (0..capacity)
                .map(|_| OwnerEntry {
                    state: AtomicU64::new(0),
                    batch: Mutex::new(None),
                })
                .collect(),
            head: AtomicU64::new(1),
            parked: AtomicBool::new(false),
        }
    }

    /// Window allocation follows identity shards and key shards, each ascending.
    /// Freeze all selected owner orders last, also ascending and deduplicated,
    /// so preflight can fail without allocating any member of the window.
    pub(super) fn with_owners<T>(
        owners: &[(usize, &Self)],
        allocate: impl FnOnce(&mut LockedOwnerOrders<'_>) -> T,
    ) -> T {
        let mut owners = owners.to_vec();
        owners.sort_unstable_by_key(|entry| entry.0);
        owners.dedup_by_key(|entry| entry.0);
        let owners = owners
            .into_iter()
            .map(|(index, queue)| (index, queue, queue.order.lock()))
            .collect();
        allocate(&mut LockedOwnerOrders { owners })
    }

    #[cfg(test)]
    pub(crate) fn reserve(&self, allocate: impl FnOnce() -> u64) -> (u64, u64) {
        let mut order = self.order.lock();
        self.reserve_ordered(&mut order, allocate)
    }

    fn reserve_ordered(&self, order: &mut u64, allocate: impl FnOnce() -> u64) -> (u64, u64) {
        let owner_sequence = *order;
        assert!(owner_sequence < u64::MAX >> 2, "owner generation exhausted");
        // Global allocation inside this owner lock makes each physical stream's
        // versions strictly increasing even when independent callers encode.
        let sequence = allocate();
        let entry = self.entry(owner_sequence);
        *entry.batch.lock() = None;
        // Release announces the initialized generation. The worker stops at
        // ALLOCATED; no incomplete frame can precede an acknowledged later one.
        entry
            .state
            .store((owner_sequence << 2) | ALLOCATED, Ordering::Release);
        *order += 1;
        (owner_sequence, sequence)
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
        batch: CompleteBatch,
        sampled: bool,
    ) -> bool {
        let entry = self.entry(owner_sequence);
        *entry.batch.lock() = Some((sequence, batch, sampled));
        // Batch handoff: the batch mutex orders the payload, and the SeqCst
        // READY store followed by parked.load is the producer's Dekker half.
        entry
            .state
            .store((owner_sequence << 2) | READY, Ordering::SeqCst);
        self.take_wake()
    }

    pub(crate) fn abort(&self, owner_sequence: u64) -> bool {
        // Abortion also wakes a worker stopped at an ALLOCATED head. It has no
        // payload or remote effect and is skipped in physical owner order.
        self.entry(owner_sequence)
            .state
            .store((owner_sequence << 2) | ABORTED, Ordering::SeqCst);
        self.take_wake()
    }

    fn take_wake(&self) -> bool {
        // SeqCst pairs with worker parked.store followed by head state reload:
        // at least one side observes the other, so a wake cannot be lost.
        self.parked.load(Ordering::SeqCst) && self.parked.swap(false, Ordering::SeqCst)
    }

    #[cfg(test)]
    pub(crate) fn take_ready(
        &self,
        fits: impl FnMut(&CompleteBatch) -> bool,
    ) -> Option<(u64, CompleteBatch, bool)> {
        self.take_ready_before(u64::MAX, fits)
    }

    pub(crate) fn take_ready_before(
        &self,
        before_owner_seq: u64,
        mut fits: impl FnMut(&CompleteBatch) -> bool,
    ) -> Option<(u64, CompleteBatch, bool)> {
        for _ in 0..self.entries.len() {
            // Only this owner worker changes head. Acquire also supports park's
            // independent diagnostic/readiness observation without stale data.
            let head = self.head.load(Ordering::Acquire);
            let entry = self.entry(head);
            if head >= before_owner_seq {
                return None;
            }
            let state = entry.state.load(Ordering::Acquire);
            if state >> 2 != head || state & 3 == ALLOCATED {
                return None;
            }
            if state & 3 == ABORTED {
                self.head.store(head + 1, Ordering::Release);
                continue;
            }
            let mut batch = entry.batch.lock();
            if !batch.as_ref().is_some_and(|(_, batch, _)| fits(batch)) {
                return None;
            }
            let batch = batch.take();
            self.head.store(head + 1, Ordering::Release);
            return batch;
        }
        None
    }

    /// Diagnostic classification of the head after a drain stopped without a
    /// rejected batch. A concurrent READY store can race with this read; a
    /// READY or ABORTED head here was not READY when the drain looked.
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

    /// True means the worker may block on its existing bounded command/wake
    /// route. A producer ignores a full wake channel: a command is already ready
    /// and the worker must check this queue before its next blocking wait.
    pub(crate) fn park(&self) -> bool {
        // Worker half of Dekker: SeqCst parked store, then head state reload.
        self.parked.store(true, Ordering::SeqCst);
        let head = self.head.load(Ordering::Acquire);
        let state = self.entry(head).state.load(Ordering::SeqCst);
        if state >> 2 == head && matches!(state & 3, READY | ABORTED) {
            self.unpark();
            false
        } else {
            true
        }
    }

    /// Whether the head entry is drainable now (READY or ABORTED), without
    /// taking a lock.
    ///
    /// `Acquire` pairs with the producer's READY store, so a worker that sees
    /// READY and then takes the batch observes the payload written before it.
    /// Only this queue's worker moves `head`, so a racing producer can change
    /// the entry at the head, never its order.
    pub(crate) fn ready_head(&self) -> bool {
        let head = self.head.load(Ordering::Acquire);
        let state = self.entry(head).state.load(Ordering::Acquire);
        // ABORTED drains like READY: `park` already exits on it, so a spin that
        // ignored it would park on an entry the worker must consume.
        state >> 2 == head && matches!(state & 3, READY | ABORTED)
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
        // SeqCst preserves the same parking/wakeup order on every wake route.
        self.parked.store(false, Ordering::SeqCst);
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
