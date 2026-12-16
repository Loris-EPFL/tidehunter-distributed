use crate::distributed::storage::{DurableBatch, LocalDbError};
use std::os::fd::OwnedFd;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::thread::{self, Thread};

use super::core::WriteCore;
use super::publisher_actor::Offered;
use std::sync::{OnceLock, Weak};

/// One owner's publication inbox capacity, counted in receipt messages.
///
/// The owner worker takes one token per message it will hand over *before* it
/// seals a frame, and the publication actor returns a token as it consumes a
/// message. A frame that was submitted can therefore never find its owner's
/// inbox full: the inbox bound is applied before the seal instead of after the
/// harvest, so submission does not wait for publication.
///
/// The count gates a bounded channel, so the owner worker is the only taker
/// and a release races only producers of tokens, never another taker. One slot
/// per message is spent at the hand-off; it returns when the actor consumes
/// the message, or on the same owner worker after an inline pass that enqueued
/// nothing. A reservation the frame does not spend returns through
/// [`PublicationPermit`]'s `Drop`. Every reserved slot is returned exactly
/// once, so a release never races another taker.
///
/// Room wait: a worker that finds no room arms `waiting` and parks in
/// `wait_for_available`. The releasing side returns slots with `SeqCst` and
/// then swaps `waiting` to wake the bound worker (thread unpark and eventfd).
/// The waiter stores `waiting = true` (SeqCst) before loading `available`
/// (SeqCst) and its closed predicate, the other half of the Dekker handshake:
/// either the waiter observes the returned slot, or the releaser observes the
/// armed waiter and wakes it. `thread::park` keeps an unpark token that
/// survives an early wake, so no wakeup is lost and no timer is used.
pub(crate) struct PublicationBudget {
    available: AtomicUsize,
    /// The owner worker is armed to park for room. See the type comment for
    /// the SeqCst handshake with `release_slots` and `notify_waiter`.
    waiting: AtomicBool,
    /// Owner worker wake channel: the worker thread token and the eventfd its
    /// io_uring wait registers. Bound once when the core binds its completion.
    wake: OnceLock<PublicationWake>,
}

struct PublicationWake {
    thread: Thread,
    eventfd: Weak<OwnedFd>,
}

impl PublicationBudget {
    pub(crate) fn new(capacity: usize) -> Arc<Self> {
        Arc::new(Self {
            available: AtomicUsize::new(capacity),
            waiting: AtomicBool::new(false),
            wake: OnceLock::new(),
        })
    }

    /// Takes `messages` slots or nothing: no caller ever holds a partial
    /// reservation, so a frame is sealed only when every one of its messages
    /// has room. The owner worker is the only taker; the actor releases a
    /// consumed message's slot and the same owner worker releases the slot of a
    /// frame it published inline, so the update races producers of tokens,
    /// never another taker.
    pub(crate) fn take(self: &Arc<Self>, messages: usize) -> Option<PublicationPermit> {
        // Relaxed: the count gates a bounded channel; the channel's own
        // synchronization carries the receipts.
        let taken = self
            .available
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |available| {
                available.checked_sub(messages)
            })
            .is_ok();
        taken.then(|| PublicationPermit {
            budget: Some(Arc::clone(self)),
            held: messages,
        })
    }

    /// Returns the slot of one consumed message.
    pub(crate) fn release(&self) {
        self.release_slots(1);
    }

    /// Returns `slots` slots and wakes a parked owner worker.
    ///
    /// SeqCst pairs with the waiter's `waiting` store and `available` load:
    /// see the type comment for the no-lost-wakeup Dekker protocol.
    pub(crate) fn release_slots(&self, slots: usize) {
        self.available.fetch_add(slots, Ordering::SeqCst);
        self.notify_waiter();
    }

    /// Binds the owner worker's wake channel. Called once when the core binds
    /// its completion route; later calls are ignored.
    pub(in crate::distributed::remote_db) fn bind_worker_wake(
        &self,
        thread: Thread,
        eventfd: Weak<OwnedFd>,
    ) {
        let _ = self.wake.set(PublicationWake { thread, eventfd });
    }

    /// Wakes the owner worker if it is armed on the room wait. `swap(false)`
    /// coalesces the slot returns of one publication pass into one wake; the
    /// worker re-arms before its next predicate load. SeqCst pairs with the
    /// worker's `waiting` store so a release and a park cannot miss each other.
    pub(in crate::distributed::remote_db) fn notify_waiter(&self) {
        if self.waiting.load(Ordering::SeqCst)
            && self.waiting.swap(false, Ordering::SeqCst)
            && let Some(wake) = self.wake.get()
        {
            if let Some(fd) = wake.eventfd.upgrade() {
                let _ = super::super::signal_worker_wake(&fd);
            }
            wake.thread.unpark();
        }
    }

    /// Blocks the calling owner worker until a slot is available or the route
    /// stops gating batches (`closed`). No timer is involved: a release or
    /// close notifies the bound waiter, and the SeqCst handshake above closes
    /// every interleaving.
    pub(in crate::distributed::remote_db) fn wait_for_available(&self, closed: impl Fn() -> bool) {
        loop {
            // Arm before the predicate load: the releasing side's SeqCst
            // increment and swap and this SeqCst load pair as a Dekker
            // handshake, so at least one side observes the other.
            self.waiting.store(true, Ordering::SeqCst);
            if self.available.load(Ordering::SeqCst) > 0 || closed() {
                self.waiting.store(false, Ordering::SeqCst);
                return;
            }
            thread::park();
            self.waiting.store(false, Ordering::SeqCst);
        }
    }

    /// Arms the waiter flag around a wait that does not use `wait_for_available`
    /// (the io_uring flight wait polls the bound eventfd). Returns `false` when
    /// the predicate already admits the worker, after disarming: the same SeqCst
    /// store-then-load handshake as `wait_for_available` closes the race with a
    /// release or close that landed just before arming.
    pub(in crate::distributed::remote_db) fn arm_waiter(&self, closed: impl Fn() -> bool) -> bool {
        self.waiting.store(true, Ordering::SeqCst);
        if self.available.load(Ordering::SeqCst) > 0 || closed() {
            self.waiting.store(false, Ordering::SeqCst);
            false
        } else {
            true
        }
    }

    /// Clears the waiter flag after an armed wait returns.
    pub(in crate::distributed::remote_db) fn disarm_waiter(&self) {
        self.waiting.store(false, Ordering::SeqCst);
    }

    /// Slots a frame may reserve now. The owner worker caps one frame's
    /// message count with it: a frame that needed more messages than the whole
    /// inbox could never reserve them, so the seal composes a smaller frame
    /// instead of waiting for room that the frame itself would prevent.
    pub(crate) fn available(&self) -> usize {
        // Relaxed: accounting only, as in `take`.
        self.available.load(Ordering::Relaxed)
    }
}

/// One frame's reserved receipt-message slots in its owner's publication inbox.
/// Dropping it returns every slot the frame did not spend.
pub(crate) struct PublicationPermit {
    budget: Option<Arc<PublicationBudget>>,
    held: usize,
}

impl PublicationPermit {
    /// Admission without a channel: a test completion, or an actor that has
    /// already stopped (its later offers are discarded, so no slot is needed).
    pub(crate) fn unmetered() -> Self {
        Self {
            budget: None,
            held: 0,
        }
    }

    /// Spends one message's slot. `false` means the frame hand-over used more
    /// messages than it reserved, which is an invariant break.
    pub(crate) fn consume(&mut self) -> bool {
        if self.budget.is_none() {
            // Unmetered admission (test route or a stopped actor) has no slot
            // to spend and no inbox that could refuse the message.
            return true;
        }
        let Some(held) = self.held.checked_sub(1) else {
            return false;
        };
        self.held = held;
        true
    }
}

impl Drop for PublicationPermit {
    fn drop(&mut self) {
        if self.held != 0
            && let Some(budget) = &self.budget
        {
            budget.release_slots(self.held);
        }
    }
}

/// The weak binding prevents a worker from keeping its shutdown owner alive.
/// Durability is still decided only by the existing ordered transport release.
pub(in crate::distributed::remote_db) struct CoreCompletion {
    core: OnceLock<Weak<WriteCore>>,
}

impl CoreCompletion {
    pub(in crate::distributed::remote_db) fn unbound() -> Self {
        Self {
            core: OnceLock::new(),
        }
    }

    pub(in crate::distributed::remote_db) fn bind(&self, core: &Arc<WriteCore>) {
        // Open owns this binding and cannot admit any batch before it returns.
        assert!(
            self.core.set(Arc::downgrade(core)).is_ok(),
            "write completion bound exactly once during open"
        );
        // The workers are already running when the core binds: register their
        // wake channels on their publication budgets so a consumed receipt
        // wakes a worker parked for room.
        core.bind_publication_wakes();
    }

    #[cfg(test)]
    fn new(core: &Arc<WriteCore>) -> Self {
        let completion = Self::unbound();
        completion.bind(core);
        completion
    }
}

impl AppendCompletion for CoreCompletion {
    fn reserve(&self, owner: u32, messages: usize) -> Option<PublicationPermit> {
        match self.core.get().and_then(Weak::upgrade) {
            Some(core) => core.publisher.try_reserve(owner, messages),
            // The engine is gone and `durable` discards, so no inbox slot is
            // needed to complete the frame's callers.
            None => Some(PublicationPermit::unmetered()),
        }
    }

    fn publication_room(&self, owner: u32) -> usize {
        match self.core.get().and_then(Weak::upgrade) {
            Some(core) => core.publisher.receipt_room(owner),
            // Every later offer is discarded, so no message is bounded.
            None => usize::MAX,
        }
    }

    fn durable(&self, owner: u32, batches: Vec<(u64, DurableBatch)>) -> Offered {
        match self.core.get().and_then(Weak::upgrade) {
            Some(core) => core.on_durable(owner, batches),
            // The engine is gone: every caller's outcome is already installed.
            None => Offered::Discarded,
        }
    }

    fn failed(&self, owner: u32, sequences: &[u64], error: LocalDbError) {
        if let Some(core) = self.core.get().and_then(Weak::upgrade) {
            core.on_append_failed(owner, sequences, error);
        }
    }

    fn await_publication_room(&self, owner: u32) {
        let Some(core) = self.core.get().and_then(Weak::upgrade) else {
            return;
        };
        core.publisher.await_room(owner, &core.concurrent_failure);
    }

    fn arm_publication_wait(&self, owner: u32) -> bool {
        let Some(core) = self.core.get().and_then(Weak::upgrade) else {
            return false;
        };
        core.publisher
            .arm_room_wait(owner, &core.concurrent_failure)
    }

    fn disarm_publication_wait(&self, owner: u32) {
        if let Some(core) = self.core.get().and_then(Weak::upgrade) {
            core.publisher.disarm_room_wait(owner);
        }
    }
}
/// One worker forms/releases groups. Visitors sample diagnostics only; relaxed
/// counters carry no payload, generation, publication or wakeup ordering.
#[derive(Default)]
#[repr(align(64))]
pub(crate) struct WorkerAccounting {
    pub(crate) bytes: AtomicUsize,
    pub(crate) groups: AtomicUsize,
    pub(crate) formed: AtomicU64,
    pub(crate) peak_groups: AtomicUsize,
    /// Group drains, batches they took, and drains per [`DrainStop`] reason.
    pub(crate) drains: AtomicU64,
    pub(crate) drain_batches: AtomicU64,
    pub(crate) drain_stops: [AtomicU64; DrainStop::COUNT],
    /// Allocations the per-stream extent queue could not hold at its cap.
    ///
    /// A cap hit is not a loss: the queue publishes the lowest dropped offset as
    /// its replay floor, so recovery re-reads that extent. The counter exists to
    /// tell "the index is a whole snapshot interval behind the owners" (sustained
    /// growth) apart from a single wide burst, and S12 reads it through
    /// `PipelineStats::allocation_cap_hits`.
    pub(crate) cap_hits: AtomicU64,
    /// Test-only exact membership of every formed group, in formation order.
    /// Pushed by the forming worker only; tests read it after durability.
    #[cfg(test)]
    pub(crate) formed_groups: parking_lot::Mutex<Vec<Vec<u64>>>,
    /// Test-only room-gate parks that found a publication reservation with no
    /// frame in flight behind it. After the gate releases its harvested
    /// receipts, `permits` and `flights` must name the same frames; a released
    /// frame left in `permits` is a receipt no message can carry, so the gate
    /// would wait for room that only that release returns. Per worker, so a
    /// concurrently running case cannot trip this test's assertion.
    #[cfg(test)]
    pub(crate) room_gate_stale_permits: AtomicU64,
}

/// Why one drain of the READY owner queue stopped.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum DrainStop {
    Empty,
    Allocated,
    Fence,
    Limit,
    Credit,
}

impl DrainStop {
    pub(crate) const COUNT: usize = 5;

    pub(crate) fn live(self) -> crate::distributed::nvmeof::live_metrics::OwnerDrainStop {
        use crate::distributed::nvmeof::live_metrics::OwnerDrainStop;
        match self {
            Self::Empty => OwnerDrainStop::Empty,
            Self::Allocated => OwnerDrainStop::Allocated,
            Self::Fence => OwnerDrainStop::Fence,
            Self::Limit => OwnerDrainStop::Limit,
            Self::Credit => OwnerDrainStop::Credit,
        }
    }
}

impl WorkerAccounting {
    pub(crate) fn record_drain(&self, batches: usize, stop: DrainStop) {
        // Relaxed: worker-only diagnostics; no payload or ordering depends on them.
        self.drains.fetch_add(1, Ordering::Relaxed);
        self.drain_batches
            .fetch_add(batches as u64, Ordering::Relaxed);
        self.drain_stops[stop as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// Mirrors the extent queue's own cap-hit count for readers outside the
    /// worker thread.
    ///
    /// The queue is the authority (it counts per `reserve`), so this stores the
    /// cumulative value rather than adding one: the worker republishes after
    /// every submission batch, and a repeated call for the same count must not
    /// double it. A per-hit add would instead need the worker to remember which
    /// hits it had already reported.
    pub(crate) fn record_allocation_cap_hits(&self, hits: u64) {
        // Relaxed: worker-only diagnostics; no payload or ordering depends on them.
        self.cap_hits.store(hits, Ordering::Relaxed);
    }
}

/// The sole owner-worker completion route. Production uses a Weak<WriteCore>;
/// an owner never publishes after that core has gone away.
pub(crate) trait AppendCompletion: Send + Sync {
    /// Reserves one receipt-message slot per message the frame will hand over,
    /// or `None` when the owner's publication inbox is at its bound. The worker
    /// asks before it seals a frame, so a submitted frame's hand-off is never
    /// refused and never waits for publication.
    fn reserve(&self, owner: u32, messages: usize) -> Option<PublicationPermit>;

    /// Receipt messages the owner's inbox can admit now. The worker seals no
    /// frame with more group messages than this, so the reservation can never
    /// exceed the inbox capacity.
    fn publication_room(&self, owner: u32) -> usize;

    /// Blocks the calling owner worker until its publication inbox has room or
    /// the publication route stopped gating batches (parallel mode, stop or
    /// failure). The worker must not hold its client mutex while blocked. The
    /// releasing side wakes it through the wake channel bound when the core
    /// bound its completion route; no timer is used.
    fn await_publication_room(&self, owner: u32);

    /// Arms the owner worker's wake channel around a wait that also polls flight
    /// completions (the io_uring wait), so a slot return signals its eventfd.
    /// Returns `false` when a slot is already free or the route stopped gating;
    /// the channel is disarmed in that case.
    fn arm_publication_wait(&self, owner: u32) -> bool;

    /// Disarms the wake channel after that wait returns.
    fn disarm_publication_wait(&self, owner: u32);

    /// Hands one frame's receipts to publication. `Offered::Retained` is an
    /// invariant break for a reserved hand-off (`hand_off` fails the stream);
    /// it is kept in the enum for the actor's own accounting.
    fn durable(&self, owner: u32, batches: Vec<(u64, DurableBatch)>) -> Offered;
    fn failed(&self, owner: u32, sequences: &[u64], error: LocalDbError);
}

/// Correlation retained through the transport's contiguous completion prefix.
/// This is worker-local work, never an input on the bounded control channel.
pub(crate) struct GroupCompletion {
    owner: u32,
    sequences: Vec<u64>,
    completion: Arc<dyn AppendCompletion>,
    charge: usize,
    accounting: Arc<WorkerAccounting>,
    /// One of this group's batches belongs to a put whose leased stage sample
    /// is armed. It rides the group through merge, deferral and reply release,
    /// so the frame that carries the batch is the cohort of that put.
    sampled: bool,
}

impl GroupCompletion {
    pub(crate) fn new(
        owner: u32,
        sequences: Vec<u64>,
        completion: Arc<dyn AppendCompletion>,
        charge: usize,
        accounting: Arc<WorkerAccounting>,
        sampled: bool,
    ) -> Self {
        // These counters bound worker-local queued plus active transport work.
        // Only this worker changes them, including GroupCompletion::drop.
        accounting.bytes.fetch_add(charge, Ordering::Relaxed);
        let groups = accounting.groups.fetch_add(1, Ordering::Relaxed) + 1;
        accounting.formed.fetch_add(1, Ordering::Relaxed);
        accounting.peak_groups.fetch_max(groups, Ordering::Relaxed);
        #[cfg(test)]
        accounting.formed_groups.lock().push(sequences.clone());
        Self {
            owner,
            sequences,
            completion,
            charge,
            accounting,
            sampled,
        }
    }

    /// True when one of this group's batches carries an armed put sample.
    pub(crate) fn sampled(&self) -> bool {
        self.sampled
    }

    pub(crate) fn send(
        mut self,
        result: Result<Vec<DurableBatch>, LocalDbError>,
    ) -> Result<Offered, LocalDbError> {
        match result {
            Ok(receipts)
                if receipts.len() == self.sequences.len()
                    && receipts
                        .iter()
                        .zip(&self.sequences)
                        .all(|(receipt, sequence)| {
                            receipt.appended().version().sequence == *sequence
                        }) =>
            {
                Ok(self
                    .completion
                    .durable(self.owner, self.sequences.drain(..).zip(receipts).collect()))
            }
            Ok(_) => {
                self.completion.failed(
                    self.owner,
                    &self.sequences,
                    LocalDbError::new("owner completion differs from queued generations"),
                );
                Err(LocalDbError::new(
                    "owner completion differs from queued generations",
                ))
            }
            Err(error) => {
                self.completion.failed(self.owner, &self.sequences, error);
                Ok(Offered::Discarded)
            }
        }
    }
}

impl Drop for GroupCompletion {
    fn drop(&mut self) {
        // Returning transport credit orders no publication data. The worker
        // cannot form its next group until this callback/drop has completed.
        self.accounting
            .bytes
            .fetch_sub(self.charge, Ordering::Relaxed);
        self.accounting.groups.fetch_sub(1, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests;
